"""spark-submit entry point for batch Gold table verification."""

from spark.verification.reconcile_batch import main

raise SystemExit(main())
