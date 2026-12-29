# DBD batch delivery and resume

Manual DBD only. Freeze the new IDs from the verified Registry selection before fetching. Default to 10 total for safety; zero means all eligible IDs, with batches of 100. A retry continues the original selection and date. Preserve existing completed receipts and provenance.

## Approaches
A: publish SQLite per batch (fragmented consumer input). B: defer all uploads (no remote progress during long runs). Approved C: verify raw per batch, then publish one SQLite snapshot for the round once all raw receipts reconcile. Never send an empty snapshot or advance on failed raw verification.

Record not_found and ambiguous_match separately with trace; retry technical failures without repeating durable successes. No schedule changes, RSS work, live traffic, or production storage writes in tests.
