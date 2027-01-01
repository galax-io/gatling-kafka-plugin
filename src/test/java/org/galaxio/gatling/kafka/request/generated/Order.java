package org.galaxio.gatling.kafka.request.generated;

import org.apache.avro.Schema;
import org.apache.avro.specific.SpecificRecordBase;

/**
 * What the Avro compiler generates for a record with one string field, cut down to what a serde
 * uses.
 */
public class Order extends SpecificRecordBase {

    public static final Schema SCHEMA$ =
            new Schema.Parser()
                    .parse(
                            "{\"type\":\"record\",\"name\":\"Order\","
                                + "\"namespace\":\"org.galaxio.gatling.kafka.request.generated\","
                                + "\"fields\":[{\"name\":\"id\",\"type\":\"string\"}]}");

    private CharSequence id;

    public Order() {}

    public Order(String id) {
        this.id = id;
    }

    public static Schema getClassSchema() {
        return SCHEMA$;
    }

    @Override
    public Schema getSchema() {
        return SCHEMA$;
    }

    @Override
    public Object get(int field) {
        return id;
    }

    @Override
    public void put(int field, Object value) {
        id = (CharSequence) value;
    }

    public String getId() {
        return id.toString();
    }
}
