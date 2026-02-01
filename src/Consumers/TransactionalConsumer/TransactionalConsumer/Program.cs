using System.Collections.Concurrent;
using Confluent.Kafka;
using Microsoft.Extensions.Configuration;
using KafkaDemo.Common.Configuration;
using KafkaDemo.Common.Constants;
using KafkaDemo.Common.Helpers;
using KafkaDemo.Common.Models;

namespace TransactionalConsumer;

/// <summary>
/// Transactional Consumer Demo - Exactly-Once Semantics
///
/// LEARNING FOCUS: Exactly-once semantics (EOS) and transactional messaging
///
/// This application demonstrates Kafka transactions for exactly-once processing:
/// - Read from "transactions" topic
/// - Process transaction (update account balance)
/// - Produce to "account-balance" and "audit-log" topics
/// - All operations are atomic (all succeed or all fail)
///
/// KEY CONCEPTS:
/// 1. Exactly-Once Semantics (EOS): Each message processed exactly once
/// 2. Transactional Producer: Groups produces and offset commits atomically
/// 3. Idempotent Producer: Prevents duplicate messages on retries
/// 4. Read-Process-Write Pattern: Atomic consume-transform-produce
/// 5. Isolation Level: ReadCommitted ensures we only see committed messages
///
/// TRANSACTION FLOW:
/// 1. BeginTransaction()
/// 2. Consume message from input topic
/// 3. Process message (business logic)
/// 4. Produce to output topics
/// 5. SendOffsetsToTransaction() - commit consumer offsets
/// 6. CommitTransaction() - atomic commit of all operations
///
/// If any step fails: AbortTransaction() - rollback everything
/// </summary>
class Program
{
    private static IConsumer<string, string>? _consumer;
    private static IProducer<string, string>? _producer;
    private static readonly CancellationTokenSource _cts = new();
    private static readonly TransactionStatistics _stats = new();
    private static readonly ConcurrentDictionary<string, decimal> _accountBalances = new();
    private static ConsumerSettings _consumerSettings = new();
    private static string _transactionalId = "txn-processor-1";
    private static int _transactionTimeoutMs = 60000;
    private static double _failureRate = 0.1;

    static void Main(string[] args)
    {
        Console.CancelKeyPress += OnCancelKeyPress;

        try
        {
            LoadConfiguration();
            DisplayStartupBanner();
            DisplayConfiguration();
            ExplainConcepts();

            // Build transactional producer first
            _producer = BuildTransactionalProducer();

            // Initialize transactions
            InitializeTransactions();

            // Build consumer
            _consumer = BuildConsumer();

            // Run transactional consumer loop
            RunTransactionalLoop();
        }
        catch (Exception ex)
        {
            ConsoleHelper.WriteError($"Fatal error: {ex.Message}");
            ConsoleHelper.WriteError(ex.StackTrace ?? "");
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
        _consumerSettings.GroupId = ConsumerGroups.TransactionProcessor;
        _consumerSettings.EnableAutoCommit = false; // Must be false for transactions
        _consumerSettings.IsolationLevel = "ReadCommitted"; // Only read committed messages

        _transactionalId = configuration["Transaction:TransactionalId"] ?? _transactionalId;
        _transactionTimeoutMs = configuration.GetValue("Transaction:TransactionTimeoutMs", 60000);
        _failureRate = configuration.GetValue("Transaction:SimulateFailureRate", 0.1);

        // Initialize some account balances
        _accountBalances["ACC001"] = 1000m;
        _accountBalances["ACC002"] = 2500m;
        _accountBalances["ACC003"] = 500m;
        _accountBalances["ACC004"] = 3000m;
        _accountBalances["ACC005"] = 1500m;
    }

    private static void DisplayStartupBanner()
    {
        ConsoleHelper.WriteHeader("TRANSACTIONAL CONSUMER - Exactly-Once Demo");
        ConsoleHelper.Write("Demonstrates Kafka transactions for exactly-once semantics.");
        ConsoleHelper.Write("Press Ctrl+C to stop and view statistics.");
        ConsoleHelper.WriteLine();
    }

    private static void DisplayConfiguration()
    {
        ConsoleHelper.WriteSubHeader("Configuration");
        ConsoleHelper.WriteConfig("Bootstrap Servers", _consumerSettings.BootstrapServers);
        ConsoleHelper.WriteConfig("Consumer Group", _consumerSettings.GroupId);
        ConsoleHelper.WriteConfig("Transactional ID", _transactionalId);
        ConsoleHelper.WriteConfig("Input Topic", TopicNames.Transactions);
        ConsoleHelper.WriteConfig("Output Topics", $"{TopicNames.AccountBalance}, {TopicNames.AuditLog}");
        ConsoleHelper.WriteConfig("Isolation Level", _consumerSettings.IsolationLevel);
        ConsoleHelper.WriteConfig("Simulated Failure Rate", $"{_failureRate * 100}%");
        ConsoleHelper.WriteLine();

        ConsoleHelper.WriteSubHeader("Initial Account Balances");
        foreach (var account in _accountBalances.OrderBy(a => a.Key))
        {
            ConsoleHelper.WriteConfig(account.Key, $"${account.Value:F2}");
        }
        ConsoleHelper.WriteLine();
    }

    private static void ExplainConcepts()
    {
        ConsoleHelper.WriteSubHeader("Kafka Concepts - Exactly-Once Semantics");

        ConsoleHelper.WriteInfo("EXACTLY-ONCE SEMANTICS (EOS):");
        ConsoleHelper.WriteInfo("  Guarantees each message is processed exactly once,");
        ConsoleHelper.WriteInfo("  even in case of failures or retries.");
        ConsoleHelper.WriteLine();

        ConsoleHelper.WriteInfo("TRANSACTIONAL PRODUCER:");
        ConsoleHelper.WriteInfo("  - Uses unique transactional.id for coordination");
        ConsoleHelper.WriteInfo("  - Groups multiple produces into atomic transactions");
        ConsoleHelper.WriteInfo("  - Includes consumer offset commits in transaction");
        ConsoleHelper.WriteLine();

        ConsoleHelper.WriteInfo("IDEMPOTENT PRODUCER:");
        ConsoleHelper.WriteInfo("  - Enabled automatically with transactions");
        ConsoleHelper.WriteInfo("  - Prevents duplicates on producer retries");
        ConsoleHelper.WriteInfo("  - Uses sequence numbers for deduplication");
        ConsoleHelper.WriteLine();

        ConsoleHelper.WriteInfo("READ-PROCESS-WRITE PATTERN:");
        ConsoleHelper.WriteInfo("  1. Begin transaction");
        ConsoleHelper.WriteInfo("  2. Consume -> Process -> Produce (can repeat)");
        ConsoleHelper.WriteInfo("  3. Send offsets to transaction");
        ConsoleHelper.WriteInfo("  4. Commit transaction (atomic)");
        ConsoleHelper.WriteLine();
    }

    private static IProducer<string, string> BuildTransactionalProducer()
    {
        var config = new ProducerConfig
        {
            BootstrapServers = _consumerSettings.BootstrapServers,
            TransactionalId = _transactionalId,
            EnableIdempotence = true, // Required for transactions
            Acks = Acks.All, // Required for transactions
            MaxInFlight = 5,
            MessageSendMaxRetries = 3,
            TransactionTimeoutMs = _transactionTimeoutMs
        };

        var producer = new ProducerBuilder<string, string>(config)
            .SetErrorHandler((_, error) =>
            {
                ConsoleHelper.WriteError($"Producer error: {error.Reason}");
            })
            .Build();

        ConsoleHelper.WriteSuccess("Transactional producer created");
        return producer;
    }

    private static void InitializeTransactions()
    {
        ConsoleHelper.WriteInfo("Initializing transactions...");

        // InitTransactions() must be called once before any transactional operations
        // It handles recovery from previous incomplete transactions
        _producer!.InitTransactions(TimeSpan.FromSeconds(30));

        ConsoleHelper.WriteSuccess("Transactions initialized successfully");
        ConsoleHelper.WriteInfo($"Transactional ID: {_transactionalId}");
        ConsoleHelper.WriteLine();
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

        consumer.Subscribe(TopicNames.Transactions);
        ConsoleHelper.WriteSuccess($"Subscribed to topic: {TopicNames.Transactions}");
        ConsoleHelper.WriteLine();

        return consumer;
    }

    private static void RunTransactionalLoop()
    {
        ConsoleHelper.WriteSubHeader("Processing Transactions (Exactly-Once)");
        ConsoleHelper.WriteInfo("Waiting for transactions...");
        ConsoleHelper.WriteLine();

        while (!_cts.Token.IsCancellationRequested)
        {
            try
            {
                var result = _consumer!.Consume(TimeSpan.FromMilliseconds(1000));

                if (result == null) continue;

                ProcessTransactionWithEOS(result);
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

    private static void ProcessTransactionWithEOS(ConsumeResult<string, string> result)
    {
        _stats.TotalReceived++;

        var transaction = JsonHelper.TryDeserialize<Transaction>(result.Message.Value);
        if (transaction == null)
        {
            ConsoleHelper.WriteWarning($"Failed to deserialize transaction");
            return;
        }

        ConsoleHelper.WriteInfo($"[BEGIN TXN] Processing: {transaction}");

        bool transactionStarted = false;

        try
        {
            // Step 1: Begin transaction
            _producer!.BeginTransaction();
            transactionStarted = true;
            ConsoleHelper.WriteDebug("  Transaction started");

            // Step 2: Process the transaction (business logic)
            var (balanceResult, auditResult) = ProcessTransaction(transaction);

            // Simulate random failure to demonstrate rollback
            if (DataGenerator.ShouldFail(_failureRate))
            {
                throw new Exception("Simulated processing failure");
            }

            // Step 3: Produce to output topics (within transaction)
            ProduceAccountBalance(balanceResult);
            ProduceAuditLog(auditResult);

            // Step 4: Send consumer offsets to transaction
            // This ensures offset commit is part of the atomic transaction
            var offsets = new List<TopicPartitionOffset>
            {
                new TopicPartitionOffset(result.TopicPartition, result.Offset + 1)
            };

            _producer.SendOffsetsToTransaction(
                offsets,
                _consumer!.ConsumerGroupMetadata,
                TimeSpan.FromSeconds(30));

            ConsoleHelper.WriteDebug("  Offsets sent to transaction");

            // Step 5: Commit transaction (atomic)
            _producer.CommitTransaction();

            _stats.Committed++;
            ConsoleHelper.WriteSuccess($"[COMMIT] {transaction.TransactionId} - " +
                $"Balance: ${balanceResult.NewBalance:F2}");
        }
        catch (Exception ex)
        {
            _stats.Aborted++;

            if (transactionStarted)
            {
                try
                {
                    // Abort transaction - rolls back all produces and offset commits
                    _producer!.AbortTransaction();
                    ConsoleHelper.WriteError($"[ABORT] {transaction.TransactionId} - {ex.Message}");
                    ConsoleHelper.WriteWarning("  Transaction rolled back - no side effects");
                }
                catch (Exception abortEx)
                {
                    ConsoleHelper.WriteError($"Failed to abort transaction: {abortEx.Message}");
                }
            }
            else
            {
                ConsoleHelper.WriteError($"[FAILED] {transaction.TransactionId} - {ex.Message}");
            }
        }
    }

    private static (AccountBalance balance, AuditLog audit) ProcessTransaction(Transaction transaction)
    {
        // Get or initialize account balance
        var currentBalance = _accountBalances.GetOrAdd(transaction.AccountId, 0m);

        // Calculate new balance
        decimal newBalance;
        if (transaction.Type == TransactionTypes.Credit)
        {
            newBalance = currentBalance + transaction.Amount;
        }
        else // Debit
        {
            newBalance = currentBalance - transaction.Amount;
            if (newBalance < 0)
            {
                throw new InvalidOperationException($"Insufficient funds: ${currentBalance:F2} < ${transaction.Amount:F2}");
            }
        }

        // Update in-memory balance (would be database in production)
        _accountBalances[transaction.AccountId] = newBalance;

        // Create balance result
        var balanceResult = new AccountBalance
        {
            BalanceId = $"BAL-{Guid.NewGuid().ToString()[..8].ToUpper()}",
            AccountId = transaction.AccountId,
            TransactionId = transaction.TransactionId,
            PreviousBalance = currentBalance,
            NewBalance = newBalance,
            Timestamp = DateTime.UtcNow
        };

        // Create audit log
        var auditResult = new AuditLog
        {
            AuditId = $"AUD-{Guid.NewGuid().ToString()[..8].ToUpper()}",
            TransactionId = transaction.TransactionId,
            Action = AuditActions.TransactionProcessed,
            Details = $"{transaction.Type} ${transaction.Amount:F2} for account {transaction.AccountId}. " +
                      $"Balance: ${currentBalance:F2} -> ${newBalance:F2}",
            Timestamp = DateTime.UtcNow
        };

        return (balanceResult, auditResult);
    }

    private static void ProduceAccountBalance(AccountBalance balance)
    {
        var message = new Message<string, string>
        {
            Key = balance.AccountId,
            Value = JsonHelper.Serialize(balance)
        };

        _producer!.Produce(TopicNames.AccountBalance, message);
        ConsoleHelper.WriteDebug($"  Produced to {TopicNames.AccountBalance}: {balance}");
    }

    private static void ProduceAuditLog(AuditLog audit)
    {
        var message = new Message<string, string>
        {
            Key = audit.TransactionId,
            Value = JsonHelper.Serialize(audit)
        };

        _producer!.Produce(TopicNames.AuditLog, message);
        ConsoleHelper.WriteDebug($"  Produced to {TopicNames.AuditLog}: {audit.Action}");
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

        // Flush any pending messages
        if (_producer != null)
        {
            try
            {
                _producer.Flush(TimeSpan.FromSeconds(10));
            }
            catch { }
            _producer.Dispose();
        }

        _consumer?.Close();
        _consumer?.Dispose();

        ConsoleHelper.WriteSuccess("Components closed");

        // Statistics
        var commitRate = _stats.TotalReceived > 0
            ? (_stats.Committed * 100.0 / _stats.TotalReceived).ToString("F1") + "%"
            : "N/A";

        var stats = new Dictionary<string, object>
        {
            ["Total Received"] = _stats.TotalReceived,
            ["Committed"] = _stats.Committed,
            ["Aborted"] = _stats.Aborted,
            ["Commit Rate"] = commitRate,
            ["Errors"] = _stats.Errors,
            ["Session Duration"] = $"{(DateTime.Now - _stats.StartTime).TotalSeconds:F1} seconds"
        };

        ConsoleHelper.WriteShutdownStats("Transactional Consumer", stats);

        // Final account balances
        ConsoleHelper.WriteSubHeader("Final Account Balances");
        foreach (var account in _accountBalances.OrderBy(a => a.Key))
        {
            ConsoleHelper.WriteConfig(account.Key, $"${account.Value:F2}");
        }

        // EOS summary
        ConsoleHelper.WriteSubHeader("Exactly-Once Summary");
        ConsoleHelper.WriteInfo($"Transactions committed: {_stats.Committed}");
        ConsoleHelper.WriteInfo($"Transactions aborted: {_stats.Aborted}");
        if (_stats.Aborted > 0)
        {
            ConsoleHelper.WriteInfo("Aborted transactions had NO side effects:");
            ConsoleHelper.WriteInfo("  - No messages produced to output topics");
            ConsoleHelper.WriteInfo("  - Consumer offsets not committed");
            ConsoleHelper.WriteInfo("  - Messages will be reprocessed on restart");
        }

        ConsoleHelper.WriteLine();
        ConsoleHelper.WriteSuccess("Goodbye!");
    }
}

/// <summary>
/// Tracks transactional consumer statistics.
/// </summary>
class TransactionStatistics
{
    public int TotalReceived { get; set; }
    public int Committed { get; set; }
    public int Aborted { get; set; }
    public int Errors { get; set; }
    public DateTime StartTime { get; } = DateTime.Now;
}
