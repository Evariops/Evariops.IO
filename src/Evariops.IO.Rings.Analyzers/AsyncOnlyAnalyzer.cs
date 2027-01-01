using System;
using System.Collections.Immutable;
using System.Linq;
using System.Threading;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace Evariops.IO.Rings.Analyzers;

/// <summary>
/// Evariops.IO.Rings is asynchronous only, and this analyzer says so at compile time. EVA1001 reports a thread blocked on
/// one of its operations (<c>Result</c>, <c>Wait</c>, <c>GetAwaiter().GetResult()</c>); EVA1002 reports a
/// synchronous use of a <c>RingStream</c> (<c>using</c>, <c>Dispose</c>, <c>Read</c>...), which throws at run time;
/// EVA1003 reports a blocking call written in code that lives on a ring (a lambda or a local function given to
/// <c>RingPool.Run</c>), which holds that ring's thread.
/// </summary>
/// <remarks>
/// The rules follow the operations of Evariops.IO.Rings itself, and of Evariops.IO.Rings.Network: a call into the library, possibly wrapped
/// (<c>AsTask</c>, <c>ConfigureAwait</c>, <c>Task.WhenAll</c>) or kept in a local variable, and a <c>RingTask</c>,
/// whatever method returned it. They do not follow the consumer's other methods. Reading the result of a task that the
/// method has awaited or tested for completion, or in the continuation given to that task, is not a blocking wait, and is
/// not reported.
/// </remarks>
[DiagnosticAnalyzer(LanguageNames.CSharp)]
public sealed class AsyncOnlyAnalyzer : DiagnosticAnalyzer
{
    public const string BlockingId = "EVA1001";
    public const string SynchronousStreamId = "EVA1002";
    public const string BlockingRingCodeId = "EVA1003";

    private const string Library = "Evariops.IO.Rings", Network = Library + ".Network";
    private const string Tasks = "System.Threading.Tasks";

    private static readonly DiagnosticDescriptor s_blocking = new(
        id: BlockingId,
        title: "Do not block on an Evariops.IO.Rings operation",
        messageFormat: "'{0}' blocks a thread on an Evariops.IO.Rings operation: await it",
        category: "Usage",
        defaultSeverity: DiagnosticSeverity.Error,
        isEnabledByDefault: true,
        description: "Evariops.IO.Rings is asynchronous only. Blocking on one of its operations holds a thread for the whole I/O, starves the thread pool, deadlocks on a ring thread and is undefined on a ValueTask that has not completed.");

    private static readonly DiagnosticDescriptor s_synchronousStream = new(
        id: SynchronousStreamId,
        title: "RingStream is asynchronous only",
        messageFormat: "'{0}' is synchronous and a RingStream refuses it: use {1}",
        category: "Usage",
        defaultSeverity: DiagnosticSeverity.Error,
        isEnabledByDefault: true,
        description: "A RingStream throws NotSupportedException on synchronous reads, writes and copies, and on Dispose or Close while it is open: closing waits for operations in flight.");

    private static readonly DiagnosticDescriptor s_blockingRingCode = new(
        id: BlockingRingCodeId,
        title: "Ring code must not block",
        messageFormat: "'{0}' blocks the thread of the ring this ring code runs on (RingPool.Run): the other code of that ring waits for it",
        category: "Usage",
        defaultSeverity: DiagnosticSeverity.Warning,
        isEnabledByDefault: true,
        description: "Ring code (started with RingPool.Run) resumes on its ring's thread, without a thread hop, on the condition that it never blocks nor computes for long: while it does, the ring's other code and its operations wait. Await an asynchronous API instead, or move the work outside RingPool.Run.");

    public override ImmutableArray<DiagnosticDescriptor> SupportedDiagnostics { get; } = ImmutableArray.Create(s_blocking, s_synchronousStream, s_blockingRingCode);

    public override void Initialize(AnalysisContext context)
    {
        context.EnableConcurrentExecution();
        context.ConfigureGeneratedCodeAnalysis(GeneratedCodeAnalysisFlags.None);
        context.RegisterCompilationStartAction(start =>
        {
            // The rules are about Evariops.IO.Rings: nothing to look at in a compilation that does not know it. Its entry point
            // anchors that test; RingStream only matters to EVA1002.
            INamedTypeSymbol? ringFile = start.Compilation.GetTypeByMetadataName("Evariops.IO.Rings.RingFile");
            if (ringFile is null || ringFile.ContainingAssembly?.Name != Library)
                return;

            INamedTypeSymbol? ringStream = start.Compilation.GetTypeByMetadataName("Evariops.IO.Rings.RingStream");
            start.RegisterOperationAction(operation => AnalyzeInvocation(operation, ringStream), OperationKind.Invocation);
            start.RegisterOperationAction(AnalyzeResult, OperationKind.PropertyReference);
            start.RegisterOperationAction(AnalyzeLock, OperationKind.Lock);
            if (ringStream is not null)
                start.RegisterOperationAction(operation => AnalyzeUsing(operation, ringStream), OperationKind.Using, OperationKind.UsingDeclaration);
        });
    }

    // =============================================================================================
    // EVA1001: blocking on an operation
    // =============================================================================================

    private static void AnalyzeResult(OperationAnalysisContext context)
    {
        var reference = (IPropertyReferenceOperation)context.Operation;
        if (reference.Property.Name != "Result" || reference.Instance is null)
            return;
        INamedTypeSymbol owner = reference.Property.ContainingType;
        if (!IsType(owner, Tasks, "Task`1") && !IsType(owner, Tasks, "ValueTask`1"))
            return;

        if (BlocksOnLibrary(reference.Instance, reference, context.CancellationToken))
            context.ReportDiagnostic(Diagnostic.Create(s_blocking, reference.Syntax.GetLocation(), "Result"));
        else if (InRingCode(reference, context.CancellationToken) && !Observed(reference.Instance, reference, context.CancellationToken))
            context.ReportDiagnostic(Diagnostic.Create(s_blockingRingCode, reference.Syntax.GetLocation(), "Result"));
    }

    private static void AnalyzeInvocation(OperationAnalysisContext context, INamedTypeSymbol? ringStream)
    {
        var invocation = (IInvocationOperation)context.Operation;
        IMethodSymbol method = invocation.TargetMethod;
        IOperation? instance = invocation.Instance;
        CancellationToken cancellationToken = context.CancellationToken;

        if (ringStream is not null && instance is not null && Derives(instance.Type, ringStream))
        {
            if (AsynchronousCounterpart(method) is { } instead)
                context.ReportDiagnostic(Diagnostic.Create(s_synchronousStream, invocation.Syntax.GetLocation(), method.Name, instead));
            return;
        }

        bool blocks = method.Name switch
        {
            "Wait" => instance is not null && IsType(method.ContainingType, Tasks, "Task")
                && BlocksOnLibrary(instance, invocation, cancellationToken),
            "GetResult" => instance is not null && IsAwaiter(method.ContainingType)
                && BlocksOnLibrary(instance, invocation, cancellationToken),
            "WaitAll" or "WaitAny" => method.IsStatic && IsType(method.ContainingType, Tasks, "Task")
                && invocation.Arguments.Any(argument => AnyElement(argument.Value, element => BlocksOnLibrary(element, invocation, cancellationToken))),
            _ => false,
        };
        if (blocks)
            context.ReportDiagnostic(Diagnostic.Create(s_blocking, invocation.Syntax.GetLocation(), method.Name));
        else if (BlocksTheThread(invocation, cancellationToken) && InRingCode(invocation, cancellationToken))
            context.ReportDiagnostic(Diagnostic.Create(s_blockingRingCode, invocation.Syntax.GetLocation(), method.Name));
    }

    // =============================================================================================
    // EVA1003: a blocking call in code that lives on a ring
    // =============================================================================================

    private static void AnalyzeLock(OperationAnalysisContext context)
    {
        var statement = (ILockOperation)context.Operation;
        if (InRingCode(statement, context.CancellationToken))
            context.ReportDiagnostic(Diagnostic.Create(s_blockingRingCode, statement.LockedValue.Syntax.GetLocation(), "lock"));
    }

    /// <summary>Calls that block the calling thread: a sleep, a wait, a synchronous system call of the BCL.</summary>
    private static bool BlocksTheThread(IInvocationOperation invocation, CancellationToken cancellationToken)
    {
        IMethodSymbol method = invocation.TargetMethod;
        INamedTypeSymbol type = method.ContainingType;
        string name = method.Name;
        string? ns = type.ContainingNamespace?.ToDisplayString();
        switch (ns)
        {
            case "System.Threading" when OnlyTries(invocation):
                return false;
            case "System.Threading":
                return type.Name switch
                {
                    "Thread" => name is "Sleep" or "Join",
                    "WaitHandle" or "EventWaitHandle" or "ManualResetEvent" or "AutoResetEvent" or "Mutex" or "Semaphore" => name is "WaitOne" or "WaitAll" or "WaitAny" or "SignalAndWait",
                    "ManualResetEventSlim" or "SemaphoreSlim" or "CountdownEvent" => name == "Wait",
                    "Monitor" => name is "Enter" or "Wait" || (name == "TryEnter" && HasTimeout(method)),
                    "Lock" => name is "Enter" or "EnterScope" || (name == "TryEnter" && HasTimeout(method)),
                    "ReaderWriterLockSlim" => name is "EnterReadLock" or "EnterWriteLock" or "EnterUpgradeableReadLock"
                        or "TryEnterReadLock" or "TryEnterWriteLock" or "TryEnterUpgradeableReadLock",
                    "Barrier" => name == "SignalAndWait",
                    "SpinWait" => name == "SpinUntil",
                    _ => false,
                };
            case Tasks:
                return name switch
                {
                    "Wait" => IsType(type, Tasks, "Task") && invocation.Instance is { } instance && !Observed(instance, invocation, cancellationToken),
                    "WaitAll" or "WaitAny" => method.IsStatic && IsType(type, Tasks, "Task"),
                    _ => false,
                };
            case "System.Runtime.CompilerServices":
                return name == "GetResult" && IsAwaiter(type) && invocation.Instance is { } awaiter && !Observed(awaiter, invocation, cancellationToken);
            case "Evariops.IO.Rings":
                return type.Name == "RingFile" && name is "Open" or "SetLength" or "TrySetValidLength"; // they wait for the system on the thread that calls
            case "System.IO":
                return type.Name switch
                {
                    "File" when name.EndsWith("Async", StringComparison.Ordinal) => false,
                    "File" => name.StartsWith("ReadAll", StringComparison.Ordinal) || name.StartsWith("WriteAll", StringComparison.Ordinal)
                        || name.StartsWith("AppendAll", StringComparison.Ordinal) || name is "Copy" or "Move" or "Replace" or "Delete",
                    "RandomAccess" => name is "Read" or "Write",
                    _ => IsStream(type) && name is "Read" or "ReadByte" or "ReadExactly" or "ReadAtLeast" or "Write" or "WriteByte" or "CopyTo" or "Flush"
                        && !StaysInMemory(invocation),
                };
            default:
                return false;
        }
    }

    private static bool HasTimeout(IMethodSymbol method) => method.Parameters.Any(IsTimeout);

    private static bool IsTimeout(IParameterSymbol parameter) => parameter.Type.SpecialType == SpecialType.System_Int32 || parameter.Type.Name == "TimeSpan";

    /// <summary>A timeout of zero, written there: the call takes what is free, or says no at once.</summary>
    private static bool OnlyTries(IInvocationOperation invocation) => invocation.Arguments.Any(argument =>
        argument.Parameter is { } parameter && IsTimeout(parameter)
        && (argument.Value.ConstantValue is { HasValue: true, Value: 0 } || argument.Value is IFieldReferenceOperation { Field: { Name: "Zero", ContainingType.Name: "TimeSpan" } }));

    /// <summary>A stream over memory blocks nobody; a copy blocks if its destination does.</summary>
    private static bool StaysInMemory(IInvocationOperation invocation) =>
        IsMemoryStream(invocation.Instance)
        && (invocation.TargetMethod.Name != "CopyTo" || invocation.Arguments.Any(argument => IsMemoryStream(argument.Value)));

    private static bool IsMemoryStream(IOperation? stream) => IsType(Unconverted(stream)?.Type, "System.IO", "MemoryStream");

    private static bool IsStream(ITypeSymbol? type)
    {
        for (ITypeSymbol? current = type; current is not null; current = current.BaseType)
        {
            if (current.Name == "Stream" && current.ContainingNamespace?.ToDisplayString() == "System.IO")
                return true;
        }

        return false;
    }

    /// <summary>
    /// The task behind <paramref name="receiver"/> was awaited or tested for completion by the enclosing method: reading
    /// its result is not a wait. Only tasks kept in a local variable can be seen so; any other is taken as a wait.
    /// </summary>
    private static bool Observed(IOperation receiver, IOperation site, CancellationToken cancellationToken)
    {
        IOperation? current = receiver;
        while (current is IConversionOperation or IParenthesizedOperation || current is IInvocationOperation { Instance: not null } wrapper && IsWrapper(wrapper.TargetMethod))
        {
            current = current switch
            {
                IConversionOperation conversion => conversion.Operand,
                IParenthesizedOperation parenthesized => parenthesized.Operand,
                IInvocationOperation invocation => invocation.Instance,
                _ => null,
            };
        }

        return current is ILocalReferenceOperation local
            && (CompletionObserved(Root(site), local.Local, cancellationToken) || InContinuationOf(local.Local, site, cancellationToken));
    }

    /// <summary>
    /// Whether <paramref name="operation"/> is written in code that lives on a ring: the body of a lambda given to
    /// <c>RingPool.Run</c>, or of a local function the enclosing method gives to it. Code in a lambda nested in that body
    /// runs wherever that lambda is run, and is not reported.
    /// </summary>
    private static bool InRingCode(IOperation operation, CancellationToken cancellationToken)
    {
        for (IOperation? current = operation.Parent; current is not null; current = current.Parent)
        {
            switch (current)
            {
                case IAnonymousFunctionOperation lambda:
                    return GivenToRun(lambda.Parent);
                case ILocalFunctionOperation local:
                    return LocalFunctionGivenToRun(local.Symbol, Root(local), cancellationToken);
            }
        }

        return false;
    }

    private static bool GivenToRun(IOperation? operation)
    {
        while (operation is IDelegateCreationOperation or IConversionOperation)
            operation = operation.Parent;
        return operation is IArgumentOperation { Parent: IInvocationOperation invocation } && IsRun(invocation.TargetMethod);
    }

    private static bool LocalFunctionGivenToRun(IMethodSymbol function, IOperation root, CancellationToken cancellationToken)
    {
        foreach (IOperation operation in root.Descendants())
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (operation is IMethodReferenceOperation reference && SymbolEqualityComparer.Default.Equals(reference.Method, function) && GivenToRun(reference.Parent))
                return true;
            if (operation is IInvocationOperation call && SymbolEqualityComparer.Default.Equals(call.TargetMethod, function)
                && call.Parent is IReturnOperation { Parent: IBlockOperation { Parent: IAnonymousFunctionOperation lambda } } && GivenToRun(lambda.Parent))
                return true; // pool.Run(() => Body())
        }

        return false;
    }

    private static bool IsRun(IMethodSymbol method) =>
        method.Name == "Run" && method.ContainingType.Name == "RingPool" && FromLibrary(method);

    /// <summary>
    /// Whether <paramref name="receiver"/> is an operation of Evariops.IO.Rings, possibly wrapped or kept in a local
    /// variable, that the enclosing method has neither awaited nor tested for completion.
    /// </summary>
    private static bool BlocksOnLibrary(IOperation receiver, IOperation site, CancellationToken cancellationToken)
    {
        IOperation? root = null;
        IOperation? current = receiver;
        for (int hops = 0; current is not null && hops < 16; hops++)
        {
            switch (current)
            {
                case IConversionOperation conversion:
                    current = conversion.Operand;
                    continue;
                case IParenthesizedOperation parenthesized:
                    current = parenthesized.Operand;
                    continue;
                case IPropertyReferenceOperation property:
                    return FromLibrary(property.Property) || IsRingTask(property.Type);
                case IInvocationOperation invocation:
                    IMethodSymbol method = invocation.TargetMethod;
                    if (invocation.Instance is not null && IsWrapper(method))
                    {
                        current = invocation.Instance; // the same operation in another shape: a RingTask's awaiter is its own
                        continue;
                    }
                    if (FromLibrary(method) || IsRingTask(method.ReturnType) || IsPipeOfConnection(invocation.Instance))
                        return true;
                    if (IsCombinator(method))
                        return invocation.Arguments.Any(argument => AnyElement(argument.Value, element => BlocksOnLibrary(element, site, cancellationToken)));
                    return false;
                case ILocalReferenceOperation local:
                    root ??= Root(site);
                    if (CompletionObserved(root, local.Local, cancellationToken) || InContinuationOf(local.Local, site, cancellationToken))
                        return false;
                    current = InitializerOf(root, local.Local, cancellationToken);
                    continue;
                default:
                    return false;
            }
        }

        return false;
    }

    private static bool FromLibrary(ISymbol symbol) => symbol.ContainingAssembly?.Name is Library or Network;

    /// <summary>What a connection receives and what it sends (<c>IRingConnection.Input</c>, <c>Output</c>) are pipes of .NET: to wait for one is to wait for the ring all the same.</summary>
    private static bool IsPipeOfConnection(IOperation? instance) =>
        Unconverted(instance) is IPropertyReferenceOperation { Instance.Type: { } owner } pipe && pipe.Property.Name is "Input" or "Output" && FromLibrary(owner);

    /// <summary>What a method of ring code returns (<c>RingTask</c>, <c>RingTask&lt;T&gt;</c>): whatever method returned it, its result comes from the rings.</summary>
    private static bool IsRingTask(ITypeSymbol? type) => type is INamedTypeSymbol { Name: "RingTask" } named && FromLibrary(named);

    /// <summary>Calls that hand the same operation on in another shape.</summary>
    private static bool IsWrapper(IMethodSymbol method) =>
        method.Name is "AsTask" or "AsValueTask" or "GetAwaiter" or "ConfigureAwait" or "Preserve" or "WaitAsync";

    private static bool IsCombinator(IMethodSymbol method) =>
        method.IsStatic && method.Name is "WhenAll" or "WhenAny" && IsType(method.ContainingType, Tasks, "Task");

    /// <summary>The elements of a params array or a collection, or the value itself.</summary>
    private static bool AnyElement(IOperation value, Func<IOperation, bool> predicate, int depth = 0)
    {
        if (predicate(value))
            return true;
        // Arrays, collection expressions and their conversions: look inside. A call or a lambda is not a container.
        if (depth >= 4 || value is IInvocationOperation or IObjectCreationOperation or IAnonymousFunctionOperation or IDelegateCreationOperation)
            return false;
        foreach (IOperation child in value.ChildOperations)
        {
            if (AnyElement(child, predicate, depth + 1))
                return true;
        }

        return false;
    }

    /// <summary>The method awaits this local, or reads its completion: reading its result then is not a blocking wait.</summary>
    private static bool CompletionObserved(IOperation root, ILocalSymbol local, CancellationToken cancellationToken, int depth = 0)
    {
        foreach (IOperation operation in root.Descendants())
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (operation is not ILocalReferenceOperation reference || !SymbolEqualityComparer.Default.Equals(reference.Local, local))
                continue;
            if (reference.Parent is IPropertyReferenceOperation { Property.Name: "IsCompleted" or "IsCompletedSuccessfully" or "IsFaulted" or "IsCanceled" or "Status" })
                return true;
            if (IsAwaited(reference))
                return true;
            // Kept in another variable, alone or combined (Task both = Task.WhenAll(a, b)), and that one observed
            if (depth < 4 && KeptIn(reference) is { } holder && !SymbolEqualityComparer.Default.Equals(holder, local)
                && CompletionObserved(root, holder, cancellationToken, depth + 1))
                return true;
        }

        return false;
    }

    /// <summary>
    /// Whether <paramref name="site"/> is in the continuation of the task or awaiter in <paramref name="local"/>, or of a
    /// combination of tasks that holds it (<c>t.ContinueWith(_ => t.Result)</c>, <c>awaiter.OnCompleted(() => awaiter.GetResult())</c>):
    /// it runs once that task has completed.
    /// </summary>
    private static bool InContinuationOf(ILocalSymbol local, IOperation site, CancellationToken cancellationToken)
    {
        IOperation root = Root(site);
        for (IOperation? current = site.Parent; current is not null; current = current.Parent)
        {
            switch (current)
            {
                case IAnonymousFunctionOperation lambda when GivenAsContinuation(lambda.Parent, local, root, cancellationToken):
                    return true;
                case ILocalFunctionOperation function when root.Descendants().Any(operation => operation is IMethodReferenceOperation reference
                    && SymbolEqualityComparer.Default.Equals(reference.Method, function.Symbol) && GivenAsContinuation(reference.Parent, local, root, cancellationToken)):
                    return true;
            }
        }

        return false;
    }

    private static bool GivenAsContinuation(IOperation? function, ILocalSymbol local, IOperation root, CancellationToken cancellationToken)
    {
        while (function is IDelegateCreationOperation or IConversionOperation)
            function = function.Parent;
        if (function is not IArgumentOperation { Parent: IInvocationOperation invocation })
            return false;
        return invocation.TargetMethod.Name switch
        {
            "ContinueWith" or "OnCompleted" or "UnsafeOnCompleted" => invocation.Instance is { } before && EndsAfter(before, local, root, cancellationToken),
            "ContinueWhenAll" => invocation.Arguments.Any(argument => AnyElement(argument.Value, element => EndsAfter(element, local, root, cancellationToken))),
            _ => false,
        };
    }

    /// <summary>Whether <paramref name="task"/>, once completed, says that the task in <paramref name="local"/> has: the same one, in another shape, or combined with others.</summary>
    private static bool EndsAfter(IOperation? task, ILocalSymbol local, IOperation root, CancellationToken cancellationToken, int depth = 0)
    {
        if (depth >= 8)
            return false;
        switch (task)
        {
            case IConversionOperation conversion:
                return EndsAfter(conversion.Operand, local, root, cancellationToken, depth + 1);
            case IParenthesizedOperation parenthesized:
                return EndsAfter(parenthesized.Operand, local, root, cancellationToken, depth + 1);
            case ILocalReferenceOperation reference:
                return SymbolEqualityComparer.Default.Equals(reference.Local, local)
                    || EndsAfter(InitializerOf(root, reference.Local, cancellationToken), local, root, cancellationToken, depth + 1);
            case IInvocationOperation { Instance: { } instance } wrapper when IsWrapper(wrapper.TargetMethod):
                return EndsAfter(instance, local, root, cancellationToken, depth + 1);
            case IInvocationOperation all when IsWhenAll(all.TargetMethod):
                return all.Arguments.Any(argument => AnyElement(argument.Value, element => EndsAfter(element, local, root, cancellationToken, depth + 1)));
            default:
                return false;
        }
    }

    /// <summary>The variable that <paramref name="reference"/> goes into, as it is, wrapped or combined.</summary>
    private static ILocalSymbol? KeptIn(IOperation reference)
    {
        for (IOperation? current = reference.Parent; current is not null; current = current.Parent)
        {
            switch (current)
            {
                case IVariableDeclaratorOperation declarator:
                    return declarator.Symbol;
                case ISimpleAssignmentOperation { Target: ILocalReferenceOperation target }:
                    return target.Local;
                case IInvocationOperation invocation when !IsWrapper(invocation.TargetMethod) && !IsWhenAll(invocation.TargetMethod):
                case IPropertyReferenceOperation or IAnonymousFunctionOperation or IBlockOperation or IExpressionStatementOperation or IAwaitOperation:
                    return null;
            }
        }

        return null;
    }

    private static bool IsWhenAll(IMethodSymbol method) => IsCombinator(method) && method.Name == "WhenAll";

    private static bool IsAwaited(IOperation reference)
    {
        IOperation current = reference;
        while (current.Parent is { } parent)
        {
            switch (parent)
            {
                case IAwaitOperation:
                    return true;
                case IInvocationOperation invocation when !IsWrapper(invocation.TargetMethod) && !IsCombinator(invocation.TargetMethod):
                case IPropertyReferenceOperation or IAnonymousFunctionOperation or IBlockOperation or IExpressionStatementOperation:
                    return false;
                default:
                    current = parent;   // an argument, a conversion, the elements of a params array...
                    continue;
            }
        }

        return false;
    }

    private static IOperation? InitializerOf(IOperation root, ILocalSymbol local, CancellationToken cancellationToken)
    {
        foreach (IOperation operation in root.Descendants())
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (operation is IVariableDeclaratorOperation declarator && SymbolEqualityComparer.Default.Equals(declarator.Symbol, local))
                return declarator.GetVariableInitializer()?.Value;
        }

        return null;
    }

    private static IOperation Root(IOperation operation)
    {
        while (operation.Parent is { } parent)
            operation = parent;
        return operation;
    }

    // =============================================================================================
    // EVA1002: synchronous use of a RingStream
    // =============================================================================================

    private static string? AsynchronousCounterpart(IMethodSymbol method) => method.Name switch
    {
        "Dispose" or "Close" => method.Parameters.IsEmpty ? "DisposeAsync (await using)" : null,
        "ReadByte" => "ReadAsync",
        "WriteByte" => "WriteAsync",
        "Read" or "ReadExactly" or "ReadAtLeast" or "Write" or "CopyTo" => method.Name + "Async",
        _ => null,
    };

    private static void AnalyzeUsing(OperationAnalysisContext context, INamedTypeSymbol ringStream)
    {
        IOperation? resources = context.Operation switch
        {
            IUsingOperation { IsAsynchronous: false } statement => statement.Resources,
            IUsingDeclarationOperation { IsAsynchronous: false } declaration => declaration.DeclarationGroup,
            _ => null,
        };

        switch (resources)
        {
            case IVariableDeclarationGroupOperation group:
                foreach (IVariableDeclarationOperation declaration in group.Declarations)
                {
                    foreach (IVariableDeclaratorOperation declarator in declaration.Declarators)
                    {
                        // "using Stream s = file.CreateReadStream()" is a RingStream too
                        if (Derives(declarator.Symbol.Type, ringStream) || Derives(Unconverted(declarator.GetVariableInitializer()?.Value)?.Type, ringStream))
                            context.ReportDiagnostic(Diagnostic.Create(s_synchronousStream, declarator.Syntax.GetLocation(), "using", "await using"));
                    }
                }

                break;
            case not null when Derives(Unconverted(resources)?.Type, ringStream):
                context.ReportDiagnostic(Diagnostic.Create(s_synchronousStream, resources.Syntax.GetLocation(), "using", "await using"));
                break;
        }
    }

    private static IOperation? Unconverted(IOperation? operation)
    {
        while (operation is IConversionOperation { IsImplicit: true } conversion)
            operation = conversion.Operand;
        return operation;
    }

    // =============================================================================================
    // Symbols
    // =============================================================================================

    private static bool IsType(ITypeSymbol? type, string @namespace, string metadataName) =>
        type is INamedTypeSymbol named
        && named.OriginalDefinition.MetadataName == metadataName
        && named.ContainingNamespace?.ToDisplayString() == @namespace;

    private static bool IsAwaiter(ITypeSymbol? type) =>
        type is not null && type.AllInterfaces.Any(i => i.Name == "INotifyCompletion" && i.ContainingNamespace?.ToDisplayString() == "System.Runtime.CompilerServices");

    private static bool Derives(ITypeSymbol? type, INamedTypeSymbol @base)
    {
        for (ITypeSymbol? current = type; current is not null; current = current.BaseType)
        {
            if (SymbolEqualityComparer.Default.Equals(current, @base))
                return true;
        }

        return false;
    }
}
