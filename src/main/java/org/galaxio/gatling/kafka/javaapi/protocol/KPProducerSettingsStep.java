package org.galaxio.gatling.kafka.javaapi.protocol;

import java.util.Map;

/**
 * @deprecated Will be replaced in gatling-kafka-plugin 3.0.0 by the new immutable javaapi.KafkaDsl,
 *     Codec and reply checks.
 */
@Deprecated(since = "2.3.0", forRemoval = true)
@SuppressWarnings("removal")
public class KPProducerSettingsStep {

    private final Map<String, Object> ps;

    public KPProducerSettingsStep(Map<String, Object> ps) {
        this.ps = ps;
    }

    public KPConsumeSettingsStep consumeSettings(Map<String, Object> cs) {
        return new KPConsumeSettingsStep(ps, cs);
    }
}
