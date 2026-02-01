using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Confluent.Kafka;
using Json.Schema;
using Microsoft.Extensions.Configuration;
using KafkaDemo.Common.Configuration;
using KafkaDemo.Common.Constants;
using KafkaDemo.Common.Helpers;
using KafkaDemo.Common.Models;

namespace SchemaConsumer;

/// <summary>
/// Schema Validation Consumer Demo - Notification Consumer
///
/// LEARNING FOCUS: Schema validation, evolution, and data contracts
///
/// This application demonstrates message schema validation:
/// - Validates incoming messages against a JSON Schema
/// - Rejects invalid messages to a separate topic
/// - Shows schema evolution (backward compatibility)
///
/// KEY CONCEPTS:
/// 1. Schema Validation: Ensure messages conform to expected structure
/// 2. Data Contracts: Agreement between producers and consumers on format
/// 3. Schema Evolution: Adding fields while maintaining compatibility
/// 4. Invalid Message Handling: Route bad messages for investigation
///
/// SCHEMA EVOLUTION EXAMPLE:
/// - v1: Required fields: notificationId, userId, message, type, timestamp
/// - v2: Added optional field: priority (backward compatible)
/// - Old consumers can still read new messages (ignore unknown fields)
/// - New consumers can read old messages (optional field may be missing)
/// </summary>
class Program
{
    private static IConsumer<string, string>? _consumer;
    private static IProducer<string, string>? _producer;
    private static readonly CancellationTokenSource _cts = new();
    private static readonly SchemaStatistics _stats = new();
    private static ConsumerSettings _consumerSettings = new();
    private static ProducerSettings _producerSettings = new();
    private static JsonSchema? _notificationSchema;
    private static bool _strictMode = true;
    private static bool _rejectInvalid = true;

    // JSON Schema for Notification messages (v2 with optional priority)
    private const string NotificationSchemaJson = """
    {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$id": "notification-schema-v2",
        "title": "Notification",
        "description": "Schema for notification messages",
        "type": "object",
        "properties": {
            "notificationId": {
                "type": "string",
                "description": "Unique identifier for the notification",
                "minLength": 1
            },
            "userId": {
                "type": "string",
                "description": "User ID to send notification to",
                "minLength": 1
            },
            "message": {
                "type": "string",
                "description": "Notification message content",
                "minLength": 1,
                "maxLength": 1000
            },
            "type": {
                "type": "string",
                "description": "Notification type",
                "enum": ["INFO", "WARNING", "ERROR", "SUCCESS"]
            },
            "timestamp": {
                "type": "string",
                "description": "ISO 8601 timestamp",
                "format": "date-time"
            },
            "priority": {
                "type": "string",
                "description": "Priority level (optional, added in v2)",
                "enum": ["LOW", "MEDIUM", "HIGH", "CRITICAL"]
            }
        },
        "required": ["notificationId", "userId", "message", "type", "timestamp"],
        "additionalProperties": false
    }
    """;

    static void Main(string[] args)
    {
        Console.CancelKeyPress += OnCancelKeyPress;

        try
        {
            LoadConfiguration();
            InitializeSchema();
            DisplayStartupBanner();
            DisplayConfiguration();
            DisplaySchemaInfo();
            ExplainConcepts();

            // Build components
            _producer = BuildProducer();
            _consumer = BuildConsumer();

            // Run consumer loop
            RunConsumerLoop();
        }
        catch (Exception ex)
        {
            ConsoleHelper.WriteError($"Fatal error: {ex.Message}");
        }
        finally
        {
            Shutdown();
        }
    }

    private static void LoadConfiguration()
    {
        var configuration = new ConfigurationBuilder()
            .SetBasePath(Directory.GetCurrentDirectory())
            .AddJsonFile("appsettings.json", optional: true)
            .Build();

        _consumerSettings = configuration.GetSection("Kafka").Get<ConsumerSettings>() ?? new ConsumerSettings();
        _consumerSettings.GroupId = ConsumerGroups.NotificationSchema;

        _producerSettings = configuration.GetSection("Kafka").Get<ProducerSettings>() ?? new ProducerSettings();

        _strictMode = configuration.GetValue("Schema:StrictMode", true);
        _rejectInvalid = configuration.GetValue("Schema:RejectInvalidMessages", true);
    }

    private static void InitializeSchema()
    {
        _notificationSchema = JsonSchema.FromText(NotificationSchemaJson);
        ConsoleHelper.WriteSuccess("JSON Schema initialized successfully");
    }

    private static void DisplayStartupBanner()
    {
        ConsoleHelper.WriteHeader("SCHEMA CONSUMER - Schema Validation Demo");
        ConsoleHelper.Write("Demonstrates message schema validation and evolution.");
        ConsoleHelper.Write("Press Ctrl+C to stop and view statistics.");
        ConsoleHelper.WriteLine();
    }

    private static void DisplayConfiguration()
    {
        ConsoleHelper.WriteSubHeader("Configuration");
        ConsoleHelper.WriteConfig("Bootstrap Servers", _consumerSettings.BootstrapServers);
        ConsoleHelper.WriteConfig("Schema Registry", _consumerSettings.SchemaRegistryUrl);
        ConsoleHelper.WriteConfig("Consumer Group", _consumerSettings.GroupId);
        ConsoleHelper.WriteConfig("Topic", TopicNames.Notifications);
        ConsoleHelper.WriteConfig("Invalid Topic", TopicNames.NotificationsInvalid);
        ConsoleHelper.WriteConfig("Strict Mode", _strictMode);
        ConsoleHelper.WriteConfig("Reject Invalid", _rejectInvalid);
        ConsoleHelper.WriteLine();
    }

    private static void DisplaySchemaInfo()
    {
        ConsoleHelper.WriteSubHeader("Schema Definition (v2)");
        ConsoleHelper.WriteInfo("Required fields:");
        ConsoleHelper.Write("  - notificationId (string, min 1 char)");
        ConsoleHelper.Write("  - userId (string, min 1 char)");
        ConsoleHelper.Write("  - message (string, 1-1000 chars)");
        ConsoleHelper.Write("  - type (enum: INFO, WARNING, ERROR, SUCCESS)");
        ConsoleHelper.Write("  - timestamp (ISO 8601 date-time)");
        ConsoleHelper.WriteLine();
        ConsoleHelper.WriteInfo("Optional fields (added in v2):");
        ConsoleHelper.Write("  - priority (enum: LOW, MEDIUM, HIGH, CRITICAL)");
        ConsoleHelper.WriteLine();
    }

    private static void ExplainConcepts()
    {
        ConsoleHelper.WriteSubHeader("Kafka Concepts - Schema Validation");

        ConsoleHelper.WriteInfo("WHY SCHEMA VALIDATION?");
        ConsoleHelper.WriteInfo("  - Catch data quality issues early");
        ConsoleHelper.WriteInfo("  - Enforce contracts between services");
        ConsoleHelper.WriteInfo("  - Prevent bad data from corrupting downstream systems");
        ConsoleHelper.WriteLine();

        ConsoleHelper.WriteInfo("SCHEMA EVOLUTION (Backward Compatibility):");
        ConsoleHelper.WriteInfo("  - New optional fields can be added safely");
        ConsoleHelper.WriteInfo("  - Old consumers ignore unknown fields");
        ConsoleHelper.WriteInfo("  - New consumers handle missing optional fields");
        ConsoleHelper.WriteLine();

        ConsoleHelper.WriteInfo("INVALID MESSAGE HANDLING:");
        ConsoleHelper.WriteInfo($"  - Invalid messages sent to: {TopicNames.NotificationsInvalid}");
        ConsoleHelper.WriteInfo("  - Includes validation errors in headers");
        ConsoleHelper.WriteLine();
    }

    private static IProducer<string, string> BuildProducer()
    {
        var config = _producerSettings.ToProducerConfig();
        return new ProducerBuilder<string, string>(config).Build();
    }

    private static IConsumer<string, string> BuildConsumer()
    {
        var config = _consumerSettings.ToConsumerConfig();

        var consumer = new ConsumerBuilder<string, string>(config)
            .SetErrorHandler((_, error) =>
            {
                ConsoleHelper.WriteError($"Consumer error: {error.Reason}");
                _stats.Errors++;
            })
            .SetPartitionsAssignedHandler((_, partitions) =>
            {
                ConsoleHelper.WriteKafka($"Partitions assigned: [{string.Join(", ", partitions.Select(p => $"P{p.Partition.Value}"))}]");
            })
            .Build();

        consumer.Subscribe(TopicNames.Notifications);
        ConsoleHelper.WriteSuccess($"Subscribed to topic: {TopicNames.Notifications}");
        ConsoleHelper.WriteLine();

        return consumer;
    }

    private static void RunConsumerLoop()
    {
        ConsoleHelper.WriteSubHeader("Validating Messages");
        ConsoleHelper.WriteInfo("Waiting for notifications...");
        ConsoleHelper.WriteLine();

        while (!_cts.Token.IsCancellationRequested)
        {
            try
            {
                var result = _consumer!.Consume(TimeSpan.FromMilliseconds(1000));

                if (result == null) continue;

                ProcessMessage(result);
            }
            catch (ConsumeException ex)
            {
                ConsoleHelper.WriteError($"Consume error: {ex.Error.Reason}");
                _stats.Errors++;
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }
    }

    private static void ProcessMessage(ConsumeResult<string, string> result)
    {
        _stats.TotalReceived++;

        // Validate the message against schema
        var validationResult = ValidateMessage(result.Message.Value);

        if (validationResult.IsValid)
        {
            HandleValidMessage(result, validationResult.Notification!);
        }
        else
        {
            HandleInvalidMessage(result, validationResult.Errors);
        }
    }

    private static ValidationResult ValidateMessage(string messageValue)
    {
        var result = new ValidationResult();

        try
        {
            // Parse JSON
            var jsonNode = JsonNode.Parse(messageValue);
            if (jsonNode == null)
            {
                result.Errors.Add("Message is not valid JSON");
                return result;
            }

            // Validate against schema
            var evalResult = _notificationSchema!.Evaluate(jsonNode, new EvaluationOptions
            {
                OutputFormat = OutputFormat.List
            });

            if (!evalResult.IsValid)
            {
                // Collect all validation errors
                foreach (var detail in evalResult.Details)
                {
                    if (detail.Errors != null)
                    {
                        foreach (var error in detail.Errors)
                        {
                            var path = detail.InstanceLocation?.ToString() ?? "root";
                            result.Errors.Add($"{path}: {error.Value}");
                        }
                    }
                }

                if (result.Errors.Count == 0)
                {
                    result.Errors.Add("Schema validation failed");
                }

                return result;
            }

            // Deserialize to strongly typed object
            var notification = JsonHelper.Deserialize<Notification>(messageValue);
            if (notification == null)
            {
                result.Errors.Add("Failed to deserialize to Notification object");
                return result;
            }

            result.IsValid = true;
            result.Notification = notification;
        }
        catch (JsonException ex)
        {
            result.Errors.Add($"JSON parsing error: {ex.Message}");
        }
        catch (Exception ex)
        {
            result.Errors.Add($"Validation error: {ex.Message}");
        }

        return result;
    }

    private static void HandleValidMessage(ConsumeResult<string, string> result, Notification notification)
    {
        _stats.Valid++;

        // Track schema version usage
        bool hasOptionalPriority = !string.IsNullOrEmpty(notification.Priority);
        if (hasOptionalPriority)
        {
            _stats.WithPriority++;
        }
        else
        {
            _stats.WithoutPriority++;
        }

        // Track by type
        _stats.TypeCounts.TryAdd(notification.Type, 0);
        _stats.TypeCounts[notification.Type]++;

        // Display the valid notification
        var priorityInfo = hasOptionalPriority ? $", Priority: {notification.Priority}" : " (no priority - v1 format)";
        ConsoleHelper.WritePartition(
            result.Partition.Value,
            result.Offset.Value,
            $"[VALID] {notification.Type}: {notification.Message}{priorityInfo}");
    }

    private static void HandleInvalidMessage(ConsumeResult<string, string> result, List<string> errors)
    {
        _stats.Invalid++;

        ConsoleHelper.WriteError($"[INVALID] P{result.Partition.Value}|O{result.Offset.Value}");
        foreach (var error in errors.Take(3)) // Show first 3 errors
        {
            ConsoleHelper.WriteWarning($"  - {error}");
        }
        if (errors.Count > 3)
        {
            ConsoleHelper.WriteWarning($"  ... and {errors.Count - 3} more error(s)");
        }

        // Send to invalid messages topic
        if (_rejectInvalid)
        {
            SendToInvalidTopic(result, errors);
        }
    }

    private static void SendToInvalidTopic(ConsumeResult<string, string> result, List<string> errors)
    {
        var headers = new Headers
        {
            { "x-validation-errors", Encoding.UTF8.GetBytes(string.Join("; ", errors)) },
            { "x-original-partition", Encoding.UTF8.GetBytes(result.Partition.Value.ToString()) },
            { "x-original-offset", Encoding.UTF8.GetBytes(result.Offset.Value.ToString()) },
            { HeaderKeys.Timestamp, Encoding.UTF8.GetBytes(DateTime.UtcNow.ToString("O")) }
        };

        var message = new Message<string, string>
        {
            Key = result.Message.Key,
            Value = result.Message.Value,
            Headers = headers
        };

        try
        {
            _producer!.Produce(TopicNames.NotificationsInvalid, message);
            _stats.SentToInvalid++;
        }
        catch (ProduceException<string, string> ex)
        {
            ConsoleHelper.WriteError($"Failed to send to invalid topic: {ex.Error.Reason}");
        }
    }

    private static void OnCancelKeyPress(object? sender, ConsoleCancelEventArgs e)
    {
        ConsoleHelper.WriteLine();
        ConsoleHelper.WriteWarning("Shutdown signal received...");
        e.Cancel = true;
        _cts.Cancel();
    }

    private static void Shutdown()
    {
        ConsoleHelper.WriteHeader("SHUTTING DOWN");

        _producer?.Flush(TimeSpan.FromSeconds(5));
        _producer?.Dispose();
        _consumer?.Close();
        _consumer?.Dispose();

        ConsoleHelper.WriteSuccess("Components closed");

        // Calculate percentages
        var validPct = _stats.TotalReceived > 0
            ? (_stats.Valid * 100.0 / _stats.TotalReceived).ToString("F1") + "%"
            : "N/A";

        var stats = new Dictionary<string, object>
        {
            ["Total Received"] = _stats.TotalReceived,
            ["Valid Messages"] = _stats.Valid,
            ["Invalid Messages"] = _stats.Invalid,
            ["Validation Rate"] = validPct,
            ["Sent to Invalid Topic"] = _stats.SentToInvalid,
            ["Consumer Errors"] = _stats.Errors,
            ["Session Duration"] = $"{(DateTime.Now - _stats.StartTime).TotalSeconds:F1} seconds"
        };

        ConsoleHelper.WriteShutdownStats("Schema Consumer", stats);

        // Schema evolution stats
        if (_stats.Valid > 0)
        {
            ConsoleHelper.WriteSubHeader("Schema Evolution Stats");
            ConsoleHelper.WriteConfig("With Priority (v2)", $"{_stats.WithPriority} messages");
            ConsoleHelper.WriteConfig("Without Priority (v1)", $"{_stats.WithoutPriority} messages");
            ConsoleHelper.WriteLine();
            ConsoleHelper.WriteInfo("Both v1 and v2 messages processed successfully!");
            ConsoleHelper.WriteInfo("This demonstrates backward-compatible schema evolution.");
        }

        // Type distribution
        if (_stats.TypeCounts.Count > 0)
        {
            ConsoleHelper.WriteSubHeader("Messages by Type");
            foreach (var type in _stats.TypeCounts.OrderByDescending(x => x.Value))
            {
                ConsoleHelper.WriteConfig(type.Key, $"{type.Value} messages");
            }
        }

        ConsoleHelper.WriteLine();
        ConsoleHelper.WriteSuccess("Goodbye!");
    }
}

/// <summary>
/// Result of schema validation.
/// </summary>
class ValidationResult
{
    public bool IsValid { get; set; }
    public Notification? Notification { get; set; }
    public List<string> Errors { get; } = new();
}

/// <summary>
/// Tracks schema consumer statistics.
/// </summary>
class SchemaStatistics
{
    public int TotalReceived { get; set; }
    public int Valid { get; set; }
    public int Invalid { get; set; }
    public int SentToInvalid { get; set; }
    public int WithPriority { get; set; }
    public int WithoutPriority { get; set; }
    public int Errors { get; set; }
    public DateTime StartTime { get; } = DateTime.Now;
    public Dictionary<string, int> TypeCounts { get; } = new();
}
