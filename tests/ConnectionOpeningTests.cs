using System.Data;
using System.Net;
using System.Net.Sockets;
using am.kon.packages.dac.primitives.Exceptions;
using Xunit;

[assembly: CaptureConsole]

namespace am.kon.packages.dac.doris.tests;

public sealed class ConnectionOpeningTests
{
    // An invalid option makes construction observable without connecting to a real database.
    private const string InvalidSettings = "UnsupportedDorisOption=probe";

    [Theory]
    [InlineData("batch")]
    [InlineData("transaction")]
    [InlineData("table")]
    [InlineData("dataSet")]
    public async Task AllPathsHoldTheSameGateUntilOpenCompletes(string owner)
    {
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromSeconds(15));
        var token = deadline.Token;

        // Only accept TCP. Withholding the greeting keeps MySql.Data inside Open without any credentials.
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        int port = ((IPEndPoint)listener.LocalEndpoint).Port;
        var first = new DataBase($"Server=127.0.0.1;Port={port};Pooling=false;Connection Timeout=10", token);
        var opening = Task.Run(() => TryOpenAsync(first, owner), token);
        using var peer = await listener.AcceptTcpClientAsync(token);

        try
        {
            // Different instance, different settings and a different return type. The constructor
            // must not run while the first call is still waiting for its greeting.
            using var cancel = CancellationTokenSource.CreateLinkedTokenSource(token);
            var waiting = new DataBase(InvalidSettings, cancel.Token)
                .ExecuteSQLBatchAsync<string>(_ => Task.FromResult("unexpected"));
            Assert.False(waiting.IsCompleted);
            cancel.Cancel();
            var error = await Assert.ThrowsAsync<DacGenericException>(() => waiting.WaitAsync(token));
            Assert.IsAssignableFrom<OperationCanceledException>(error.InnerException);

            // Cancelling a waiter must not release the permit that the first caller still owns.
            var next = new DataBase(InvalidSettings, token)
                .ExecuteTransactionalSQLBatchAsync<int>(_ => Task.FromResult(1));
            Assert.False(next.IsCompleted);
            peer.Close();
            await opening.WaitAsync(token);
            var failure = await Assert.ThrowsAsync<DacGenericException>(() => next.WaitAsync(token));
            Assert.IsAssignableFrom<ArgumentException>(failure.InnerException);
        }
        finally
        {
            peer.Close();
            await opening.WaitAsync(token);
        }
    }

    private static async Task TryOpenAsync(DataBase database, string owner)
    {
        // Closing the peer deliberately fails the handshake. Exercise the public suppression flags.
        switch (owner)
        {
            case "batch":
                await database.ExecuteSQLBatchAsync<int>(_ => Task.FromResult(1),
                    throwDbException: false, throwSystemException: false);
                break;
            case "transaction":
                await database.ExecuteTransactionalSQLBatchAsync<int>(_ => Task.FromResult(1),
                    throwDbException: false, throwSystemException: false);
                break;
            case "table":
                database.GetDataTable("SELECT 1", Array.Empty<IDataParameter>(),
                    throwDbException: false, throwSystemException: false);
                break;
            case "dataSet":
                database.GetDataSet("SELECT 1", Array.Empty<IDataParameter>(),
                    throwDbException: false, throwSystemException: false);
                break;
            default:
                throw new ArgumentOutOfRangeException(nameof(owner));
        }
    }

    [Fact]
    public async Task FailedConstructionDoesNotBlockLaterOpens()
    {
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromSeconds(5));
        var db = new DataBase(InvalidSettings, deadline.Token);
        var sync = Assert.Throws<DacGenericException>(() =>
            db.GetDataTable("SELECT 1", Array.Empty<IDataParameter>()));
        Assert.IsAssignableFrom<ArgumentException>(sync.InnerException);
        var asyncError = await Assert.ThrowsAsync<DacGenericException>(() =>
            db.ExecuteSQLBatchAsync<int>(_ => Task.FromResult(1)));
        Assert.IsAssignableFrom<ArgumentException>(asyncError.InnerException);
        var retry = await Assert.ThrowsAsync<DacGenericException>(() =>
            db.ExecuteTransactionalSQLBatchAsync<int>(_ => Task.FromResult(1)));
        Assert.IsAssignableFrom<ArgumentException>(retry.InnerException);
    }

    [Fact]
    public void InvalidFillTargetIsRejectedBeforeConnectionConstruction()
    {
        // A constructor error would hide the more useful invalid-target error.
        var db = new DataBase(InvalidSettings, TestContext.Current.CancellationToken);
        var error = Assert.Throws<DacGenericException>(() =>
            db.FillData(42, "SELECT 1", Array.Empty<IDataParameter>()));
        Assert.Contains("Int32", error.Message);
        db.FillData(42, "SELECT 1", Array.Empty<IDataParameter>(), throwSystemException: false);
    }
}
