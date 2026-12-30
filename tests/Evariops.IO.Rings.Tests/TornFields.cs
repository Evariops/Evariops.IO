using System.Reflection;
using System.Runtime.CompilerServices;

namespace Evariops.IO.Rings.Tests;

/// <summary>
/// Finds the fields that a thread may read while another has written half of them: those of a structure with more than one value in it, a
/// <see cref="Nullable{T}"/> for one, which has its mark beside its value. Two values are two writes and two reads, whatever their size: compiled code
/// reads the value of a nullable, then its mark.
/// </summary>
/// <remarks>What it does not see: the elements of an array, what a pointer leads to, and the order of two fields of one value each.</remarks>
internal static class TornFields
{
    /// <summary>
    /// The fields of <paramref name="library"/> that nothing explains, and the explanations without a field. A static one has no owner and no moment when
    /// it is handed over: none explains it, unless each thread has its own.
    /// </summary>
    /// <param name="library">Where to look.</param>
    /// <param name="explained">Type and field, and why no thread ever reads it while another writes it.</param>
    public static IEnumerable<string> In(Assembly library, params (string Field, string Why)[] explained)
    {
        const BindingFlags Declared = BindingFlags.Static | BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.DeclaredOnly;
        var unseen = explained.Select(e => e.Field).ToHashSet();
        foreach (Type type in library.GetTypes().Where(t => !t.IsByRefLike && !t.Name.Contains('<', StringComparison.Ordinal))) // on a stack; the compiler's own
        {
            foreach (FieldInfo field in type.GetFields(Declared))
            {
                if (field.IsInitOnly || field.IsLiteral || field.IsDefined(typeof(ThreadStaticAttribute)) || Values(field.FieldType) < 2)
                    continue;
                string name = Name(type) + "." + PropertyOr(field.Name);
                if (field.IsStatic)
                    yield return $"{name} is static: put it behind a reference (Once<T>)";
                else if (!unseen.Remove(name))
                    yield return $"{name}, a {field.FieldType.Name}: who writes it, who reads it, and what keeps them apart?";
            }
        }

        foreach (string gone in unseen)
            yield return $"{gone} is explained, and is no such field any more";
    }

    private static int Values(Type type)
    {
        if (!type.IsValueType || type.IsPrimitive || type.IsEnum)
            return 1;
        int values = type.GetFields(BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic).Sum(f => Values(f.FieldType));
        return type.GetCustomAttribute<InlineArrayAttribute>() is { } array ? values * array.Length : values;
    }

    private static string Name(Type type) => (type.DeclaringType is { } outer ? Name(outer) + "." : "") + type.Name.Split('`')[0];

    private static string PropertyOr(string field) => field.StartsWith('<') ? field[1..field.IndexOf('>', StringComparison.Ordinal)] : field;
}
