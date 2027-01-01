package example.cache;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

class CacheDemoTest {
    @Test
    @Timeout(60)
    void aLateFillCannotReplaceTheCommittedWrite() throws Exception {
        CacheDemo.main(new String[0]);
    }
}
