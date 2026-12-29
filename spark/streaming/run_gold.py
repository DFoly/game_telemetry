"""spark-submit entry point that imports the Gold streaming job."""

from spark.streaming.gold import main

raise SystemExit(main())
