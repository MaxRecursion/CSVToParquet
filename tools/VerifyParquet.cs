// Run with the .NET 10 SDK, from the repository root.
// dotnet run --file tools/VerifyParquet.cs -- books.duckdb main.ledger from-json.parquet from-csv.parquet
#:package DuckDB.NET.Data.Full@1.5.5
#:property PublishAot=false

using DuckDB.NET.Data;

if (args.Length < 3)
{
    Console.Error.WriteLine("Usage: VerifyParquet <source.duckdb> <[schema.]table> <output.parquet> [...]");
    Console.Error.WriteLine("   or: VerifyParquet --reference-parquet <trusted.parquet> <output.parquet> [...]");
    return 2;
}

try
{
    using var db = new DuckDBConnection("Data Source=:memory:");
    db.Open();
    string reference;
    if (args[0] == "--reference-parquet")
    {
        reference = ScanParquet(args[1]);
    }
    else
    {
        var table = args[1].Split('.');
        if (table.Length > 2 || table.Any(string.IsNullOrWhiteSpace))
            throw new ArgumentException("Supply a table or schema.table name.");
        Execute(db, $"ATTACH {Literal(ExistingFile(args[0]))} AS reference_db (READ_ONLY)");
        reference = $"reference_db.{Identifier(table.Length == 2 ? table[0] : "main")}.{Identifier(table[^1])}";
    }

    // One database snapshot covers the reference schema, count and both comparisons for every file.
    Execute(db, "BEGIN TRANSACTION");
    Execute(db, $"CREATE TEMP VIEW expected AS SELECT * FROM {reference}");
    var expectedSchema = Schema(db, "expected");
    var expectedCount = Count(db, "expected");
    var passed = true;
    foreach (var file in args.Skip(2))
    {
        Execute(db, $"CREATE OR REPLACE TEMP VIEW actual AS SELECT * FROM {ScanParquet(file)}");
        var actualSchema = Schema(db, "actual");
        var actualCount = Count(db, "actual");
        if (!actualSchema.SequenceEqual(expectedSchema))
        {
            Console.WriteLine($"FAIL {file}  rows={actualCount}, expected={expectedCount}, schema differs");
            Console.WriteLine($"  Expected: {string.Join(", ", expectedSchema)}");
            Console.WriteLine($"  Actual:   {string.Join(", ", actualSchema)}");
            passed = false;
            continue;
        }

        using var query = db.CreateCommand();
        query.CommandText = """
            SELECT (SELECT count(*) FROM (FROM expected EXCEPT ALL FROM actual)) AS missing,
                   (SELECT count(*) FROM (FROM actual EXCEPT ALL FROM expected)) AS unexpected
            """;
        using var reader = query.ExecuteReader();
        reader.Read();
        var missing = reader.GetInt64(0);
        var unexpected = reader.GetInt64(1);
        var equal = actualCount == expectedCount && missing == 0 && unexpected == 0;
        Console.WriteLine($"{(equal ? "PASS" : "FAIL")} {file}  rows={actualCount}, expected={expectedCount}, missing={missing}, unexpected={unexpected}");
        passed &= equal;
    }
    Execute(db, "COMMIT");
    return passed ? 0 : 1;
}
catch (Exception error)
{
    Console.Error.WriteLine(error.Message);
    return 2;
}

static string ExistingFile(string name) =>
    File.Exists(name) ? Path.GetFullPath(name) : throw new FileNotFoundException($"File does not exist: {name}");

static string Literal(string value) => "'" + value.Replace("'", "''") + "'";
static string Identifier(string value) => "\"" + value.Replace("\"", "\"\"") + "\"";

static string ScanParquet(string name)
{
    var path = ExistingFile(name);
    // DuckDB expands filesystem globs even on read_parquet's single-string overload.
    if (path.IndexOfAny(['?', '*', '[']) >= 0)
        throw new ArgumentException($"Use a literal file path without glob characters: {path}");
    return $"read_parquet({Literal(path)}, hive_partitioning=false)";
}

static void Execute(DuckDBConnection db, string sql)
{
    using var command = db.CreateCommand();
    command.CommandText = sql;
    command.ExecuteNonQuery();
}

static List<(string Name, string Type)> Schema(DuckDBConnection db, string relation)
{
    using var command = db.CreateCommand();
    command.CommandText = $"DESCRIBE SELECT * FROM {relation}";
    using var reader = command.ExecuteReader();
    var columns = new List<(string, string)>();
    while (reader.Read()) columns.Add((reader.GetString(0), reader.GetString(1)));
    return columns;
}

static long Count(DuckDBConnection db, string relation)
{
    using var command = db.CreateCommand();
    command.CommandText = $"SELECT count(*) FROM {relation}";
    return (long)command.ExecuteScalar()!;
}
