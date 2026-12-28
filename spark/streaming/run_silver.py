"""spark-submit entry point that imports the Silver job as a package."""

from spark.streaming.silver import main

raise SystemExit(main())
