# ADR 003 · Isolate row failures before applying the gate

Accepted. Versioned JSON defines SQL predicates, severity and allowed failure rates. PySpark shares the contract and writes rule evidence for batch and streaming sources. PostgreSQL holds quarantine payloads so an operator can trace a rejected record without opening files. The raw originals remain in Bronze.

Stopping Kafka on one bad message risks a permanently blocked partition. Silently dropping records makes failures hard to investigate. The default live policy keeps valid messages moving and raises findings. Incomplete batch days fail publication. A configurable policy still requires code review, especially because the rules contain executable Spark SQL.
