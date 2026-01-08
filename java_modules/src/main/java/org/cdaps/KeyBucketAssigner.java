package org.cdaps;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.streaming.api.functions.sink.filesystem.BucketAssigner;
import org.apache.flink.streaming.api.functions.sink.filesystem.bucketassigners.SimpleVersionedStringSerializer;
import org.apache.flink.types.Row;

import java.util.Objects;

@PublicEvolving
public class KeyBucketAssigner<IN> implements BucketAssigner<IN, String> {
    private static final long serialVersionUID = 1L;
    private String key;

    public KeyBucketAssigner(String key) {
        this.key = key;
    }

    @Override
    public String getBucketId(IN element, BucketAssigner.Context context) {
        return key + '=' + Objects.requireNonNull(((Row) element).getField(key));
    }

    @Override
    public SimpleVersionedSerializer<String> getSerializer() {
        return SimpleVersionedStringSerializer.INSTANCE;
    }

    @Override
    public String toString() {
        return "KeyBucketAssigner{" + "key='" + key + "'}";
    }
}
