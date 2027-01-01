package com.qingteng.cacheenhance.compare;

/** Only the cache integration changes between test cases. All application methods go through a proxy. */
interface Adapter extends AutoCloseable {
    String read(String id, Runnable afterSelect);
    String update(String id, String value, boolean rollback, Runnable afterCommit);
    void invalidate(String id, String value, Runnable afterCommit);
    String peek(String id);
    int loads();
    @Override void close();
}
