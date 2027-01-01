package com.qingteng.cacheenhance.lab;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

/** Entry point for scripts/lab.py. Reuse the reactor class path for the worker JVMs. */
@EnabledIfEnvironmentVariable(named = "CACHE_LAB_MODE", matches = ".+")
class LabTest {
    @Test
    void execute() throws Exception {
        switch (System.getenv("CACHE_LAB_MODE")) {
            case "benchmark": Benchmark.run(); break;
            case "memory": ScaleProbe.memory(); break;
            case "multi": ScaleProbe.multi(); break;
            case "mysql": MysqlProbe.run(); break;
            case "transport": TransportProbe.run(); break;
            case "soak": SoakProbe.run(); break;
            default: throw new IllegalArgumentException("Unknown experiment");
        }
    }
}
