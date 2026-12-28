"""spark-submit entry point that imports the dimension sync job as a package."""

from spark.batch.sync_dims import main

raise SystemExit(main())
