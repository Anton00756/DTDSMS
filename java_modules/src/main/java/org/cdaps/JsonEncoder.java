package org.cdaps;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.api.common.serialization.Encoder;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.Charset;
import java.util.Objects;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.types.Row;

@PublicEvolving
public class JsonEncoder<IN> implements Encoder<IN> {
    private static final long serialVersionUID = 1L;
    private String charsetName;
    private transient Charset charset;

    public JsonEncoder() {
        this("UTF-8");
    }

    public JsonEncoder(String charsetName) {
        this.charsetName = charsetName;
    }

    @Override
    public void encode(IN element, OutputStream stream) throws IOException {
        if (charset == null) {
            charset = Charset.forName(charsetName);
        }

        Row row = (Row) element;
        ObjectNode data = new ObjectMapper().createObjectNode();
        for (String key : Objects.requireNonNull(row.getFieldNames(true)))
            data.put(key, Objects.requireNonNull(row.getField(key)).toString());
        stream.write(new ObjectMapper().writer().withDefaultPrettyPrinter().writeValueAsString(data).getBytes(charset));
        stream.write('\n');
    }
}