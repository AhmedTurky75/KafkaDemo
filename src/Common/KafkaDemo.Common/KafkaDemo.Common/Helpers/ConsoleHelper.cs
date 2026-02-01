namespace KafkaDemo.Common.Helpers;

/// <summary>
/// Helper class for color-coded console output.
/// Provides consistent formatting across all Kafka demo applications.
/// </summary>
public static class ConsoleHelper
{
    private static readonly object _lock = new();

    /// <summary>
    /// Writes an informational message in cyan.
    /// </summary>
    public static void WriteInfo(string message)
    {
        WriteColored($"[INFO] {message}", ConsoleColor.Cyan);
    }

    /// <summary>
    /// Writes a success message in green.
    /// </summary>
    public static void WriteSuccess(string message)
    {
        WriteColored($"[OK] {message}", ConsoleColor.Green);
    }

    /// <summary>
    /// Writes a warning message in yellow.
    /// </summary>
    public static void WriteWarning(string message)
    {
        WriteColored($"[WARN] {message}", ConsoleColor.Yellow);
    }

    /// <summary>
    /// Writes an error message in red.
    /// </summary>
    public static void WriteError(string message)
    {
        WriteColored($"[ERROR] {message}", ConsoleColor.Red);
    }

    /// <summary>
    /// Writes a debug message in gray.
    /// </summary>
    public static void WriteDebug(string message)
    {
        WriteColored($"[DEBUG] {message}", ConsoleColor.Gray);
    }

    /// <summary>
    /// Writes a message received from Kafka in magenta.
    /// </summary>
    public static void WriteMessage(string message)
    {
        WriteColored($"[MSG] {message}", ConsoleColor.Magenta);
    }

    /// <summary>
    /// Writes a Kafka-specific event in blue.
    /// </summary>
    public static void WriteKafka(string message)
    {
        WriteColored($"[KAFKA] {message}", ConsoleColor.Blue);
    }

    /// <summary>
    /// Writes a metrics/stats message in dark cyan.
    /// </summary>
    public static void WriteStats(string message)
    {
        WriteColored($"[STATS] {message}", ConsoleColor.DarkCyan);
    }

    /// <summary>
    /// Writes a section header with decoration.
    /// </summary>
    public static void WriteHeader(string title)
    {
        lock (_lock)
        {
            Console.ForegroundColor = ConsoleColor.White;
            Console.WriteLine();
            Console.WriteLine(new string('=', 60));
            Console.WriteLine($"  {title}");
            Console.WriteLine(new string('=', 60));
            Console.ResetColor();
        }
    }

    /// <summary>
    /// Writes a sub-section header.
    /// </summary>
    public static void WriteSubHeader(string title)
    {
        lock (_lock)
        {
            Console.ForegroundColor = ConsoleColor.White;
            Console.WriteLine();
            Console.WriteLine($"--- {title} ---");
            Console.ResetColor();
        }
    }

    /// <summary>
    /// Writes a key-value pair for configuration display.
    /// </summary>
    public static void WriteConfig(string key, object? value)
    {
        lock (_lock)
        {
            Console.ForegroundColor = ConsoleColor.DarkGray;
            Console.Write($"  {key}: ");
            Console.ForegroundColor = ConsoleColor.White;
            Console.WriteLine(value?.ToString() ?? "null");
            Console.ResetColor();
        }
    }

    /// <summary>
    /// Writes a blank line.
    /// </summary>
    public static void WriteLine()
    {
        Console.WriteLine();
    }

    /// <summary>
    /// Writes text without any formatting prefix.
    /// </summary>
    public static void Write(string message)
    {
        lock (_lock)
        {
            Console.WriteLine(message);
        }
    }

    /// <summary>
    /// Writes a timestamped message.
    /// </summary>
    public static void WriteTimestamped(string message, ConsoleColor color = ConsoleColor.White)
    {
        WriteColored($"[{DateTime.Now:HH:mm:ss.fff}] {message}", color);
    }

    /// <summary>
    /// Writes a partition info message.
    /// </summary>
    public static void WritePartition(int partition, long offset, string message)
    {
        lock (_lock)
        {
            Console.ForegroundColor = ConsoleColor.DarkYellow;
            Console.Write($"[P{partition}|O{offset}] ");
            Console.ForegroundColor = ConsoleColor.White;
            Console.WriteLine(message);
            Console.ResetColor();
        }
    }

    /// <summary>
    /// Displays a menu and returns the selected option.
    /// </summary>
    public static int ShowMenu(string title, string[] options)
    {
        WriteHeader(title);

        for (int i = 0; i < options.Length; i++)
        {
            lock (_lock)
            {
                Console.ForegroundColor = ConsoleColor.Yellow;
                Console.Write($"  [{i + 1}] ");
                Console.ForegroundColor = ConsoleColor.White;
                Console.WriteLine(options[i]);
                Console.ResetColor();
            }
        }

        Console.WriteLine();
        Console.Write("Select option: ");

        while (true)
        {
            if (int.TryParse(Console.ReadLine(), out int selection) &&
                selection >= 1 && selection <= options.Length)
            {
                return selection;
            }
            WriteWarning($"Please enter a number between 1 and {options.Length}");
            Console.Write("Select option: ");
        }
    }

    /// <summary>
    /// Displays shutdown statistics.
    /// </summary>
    public static void WriteShutdownStats(string appName, Dictionary<string, object> stats)
    {
        WriteHeader($"{appName} - Shutdown Statistics");
        foreach (var stat in stats)
        {
            WriteConfig(stat.Key, stat.Value);
        }
        WriteLine();
    }

    /// <summary>
    /// Clears the current line in the console.
    /// </summary>
    public static void ClearLine()
    {
        lock (_lock)
        {
            Console.SetCursorPosition(0, Console.CursorTop);
            Console.Write(new string(' ', Console.WindowWidth - 1));
            Console.SetCursorPosition(0, Console.CursorTop);
        }
    }

    private static void WriteColored(string message, ConsoleColor color)
    {
        lock (_lock)
        {
            var timestamp = DateTime.Now.ToString("HH:mm:ss");
            Console.ForegroundColor = ConsoleColor.DarkGray;
            Console.Write($"{timestamp} ");
            Console.ForegroundColor = color;
            Console.WriteLine(message);
            Console.ResetColor();
        }
    }
}
