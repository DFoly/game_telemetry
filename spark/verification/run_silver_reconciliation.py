"""spark-submit entry point for the Silver reconciliation batch job."""

from spark.verification.reconcile_silver import main

raise SystemExit(main())
