"""spark-submit entry point that imports the job as an installed package."""

from spark.streaming.bronze import main

raise SystemExit(main())
