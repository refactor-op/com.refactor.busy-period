# com.refactor.busy-period

Unity 6000.3 C# package that serializes UniTask work into interruptible or uninterruptible busy periods bounded by explicit activate and deactivate callbacks.

## Install

Add both entries to `Packages/manifest.json` because Unity does not resolve nested Git dependencies:

```json
{
  "dependencies": {
    "com.refactor.busy-period": "https://github.com/refactor-op/com.refactor.busy-period.git",
    "com.cysharp.unitask": "https://github.com/Cysharp/UniTask.git?path=src/UniTask/Assets/Plugins/UniTask#2e993ff18f28c931602a07292df0b0804eebef99"
  }
}
```

## API

```csharp
var strand = BusyPeriod.Interruptible<State, Work>(
    state,
    ActivateAsync,
    InvokeAsync,
    DeactivateAsync);

BusyPeriodResponse response = strand.Dispatch(work);
await response.Work;
await response.Period;
```

| Member | Contract |
|---|---|
| `Interruptible` | Work arriving during deactivate joins the current period, cancels deactivation, and reactivates before invocation. |
| `Uninterruptible` | Work arriving during deactivate waits for a later period. |
| `Work` | Settles for one submitted item and has one consumer. |
| `Period` | Settles for the admitting busy period and supports multiple consumers. |

Activation and deactivation failures fail the period. Invocation failure affects only that item. Dispatch is thread-safe, and synchronous callbacks may complete before `Dispatch` returns.

## Verification

The public dispatch lifecycle has a headless process regression suite:

```text
dotnet run --project verification~/headless/Headless.csproj
```

## Host Requirements

Requires Unity 6000.3 and UniTask 2.5.11 for package use and .NET 8 SDK for the headless regression suite.
