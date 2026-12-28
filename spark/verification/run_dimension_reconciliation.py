"""spark-submit entry point for the dimension reconciliation batch job."""

from spark.verification.reconcile_dimensions import main

raise SystemExit(main())
