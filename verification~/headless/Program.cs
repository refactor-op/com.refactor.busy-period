using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Cysharp.Threading.Tasks;
using Refactor.BusyPeriod;

public static class Program
{
    private static int _checks;

    public static int Main() => RunAsync().GetAwaiter().GetResult();

    private static async Task<int> RunAsync()
    {
        try
        {
            await TestUninterruptible();
            await TestInterruptible();
            Console.WriteLine($"busy-period headless e2e passed: {_checks} checks");
            return 0;
        }
        catch (Exception failure)
        {
            Console.Error.WriteLine(failure.Message);
            return 1;
        }
    }

    private static async Task TestUninterruptible()
    {
        var events = new List<string>();
        var strand = BusyPeriod.Uninterruptible<object, int>(
            new object(),
            state => { AddEvent(events, "activate"); return UniTask.CompletedTask; },
            (state, work) => { AddEvent(events, $"invoke{work}"); return UniTask.CompletedTask; },
            state => { AddEvent(events, "deactivate"); return UniTask.CompletedTask; });

        var response = strand.Dispatch(1);
        await WithTimeout(async () =>
        {
            await response.Work;
            await response.Period;
        }, "uninterruptible completion");

        Equal("activate,invoke1,deactivate", string.Join(",", events), "uninterruptible event order");
    }

    private static async Task TestInterruptible()
    {
        var events = new List<string>();
        var entered = new UniTaskCompletionSource();
        var release = new UniTaskCompletionSource();

        async UniTask Deactivate(object state, CancellationToken cancellation)
        {
            AddEvent(events, "deactivate-start");
            entered.TrySetResult();
            await release.Task;
            AddEvent(events, cancellation.IsCancellationRequested ? "deactivate-canceled" : "deactivate-complete");
        }

        var strand = BusyPeriod.Interruptible<object, int>(
            new object(),
            state => { AddEvent(events, "activate"); return UniTask.CompletedTask; },
            (state, work) => { AddEvent(events, $"invoke{work}"); return UniTask.CompletedTask; },
            Deactivate);

        var first = strand.Dispatch(1);
        await WithTimeout(async () => await first.Work, "first work completion");
        await WithTimeout(async () => await entered.Task, "deactivation entry");

        var second = strand.Dispatch(2);
        release.TrySetResult();
        await WithTimeout(async () =>
        {
            await second.Work;
            await second.Period;
        }, "interrupted period completion");

        Equal(
            "activate,invoke1,deactivate-start,deactivate-canceled,activate,invoke2,deactivate-start,deactivate-complete",
            string.Join(",", events),
            "interruptible event order");
    }

    private static void AddEvent(List<string> events, string value)
    {
        lock (events)
            events.Add(value);
    }

    private static async Task WithTimeout(Func<Task> action, string name)
    {
        var task = action();
        if (await Task.WhenAny(task, Task.Delay(2000)) != task)
            throw new InvalidOperationException($"{name}: timed out");
        await task;
    }

    private static void Equal(string expected, string actual, string name)
    {
        _checks++;
        if (expected != actual)
            throw new InvalidOperationException($"{name}: expected {expected}, got {actual}");
    }
}
