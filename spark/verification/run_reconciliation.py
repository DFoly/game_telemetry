"""spark-submit entry point for the batch reconciliation verifier."""

from spark.verification.reconcile_tables import main

raise SystemExit(main())
