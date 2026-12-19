# Five-minute demonstration

1. **Start locally, 30 seconds.** Run `python scripts/demo.py` before sharing the screen. Show only the browser. Use the administrator token privately and choose December 18, 2026.
2. **Follow the money, 60 seconds.** Show approved and settled totals on Overview. Switch to December 17 and back to show the plotted window changing. In Transactions, filter declines and open the rolling totals. Point out masked account IDs.
3. **Explain an exception, 60 seconds.** Select AMOUNT_MISMATCH in Reconciliation. Trace the one-paise variance. Show why signed netting can conceal offsetting errors. Open Data Quality to distinguish rejected input from accepted transactions with settlement issues.
4. **Challenge the model, 60 seconds.** Compare the seed 42 confusion matrices. Rules found 263 of 420 injected events, while Isolation Forest found 204. The forest produced fewer false positives. Discuss why these synthetic results cannot predict real fraud.
5. **Verify a report, 45 seconds.** Follow an explanation back to its aggregate, show pending human review and download the verified CSV. Show a batch fingerprint in Pipeline Monitoring and distinguish recorded DAG tests from scheduling.
6. **Close, 45 seconds.** Show Benchmarks and discuss local Spark startup. Open Governance, sign out and use a viewer token privately to demonstrate blocked detail access. Stop the launcher with Ctrl+C.
