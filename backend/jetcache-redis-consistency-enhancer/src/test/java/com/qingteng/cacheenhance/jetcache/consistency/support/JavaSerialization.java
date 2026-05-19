package com.qingteng.cacheenhance.jetcache.consistency.support;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;

public final class JavaSerialization {

    private JavaSerialization() {
    }

    public static byte[] serialize(Object value) {
        try {
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            ObjectOutputStream oos = new ObjectOutputStream(bos);
            oos.writeObject(value);
            oos.close();
            return bos.toByteArray();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    public static Object deserialize(byte[] value) {
        try {
            ObjectInputStream ois = new ObjectInputStream(new ByteArrayInputStream(value));
            return ois.readObject();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
