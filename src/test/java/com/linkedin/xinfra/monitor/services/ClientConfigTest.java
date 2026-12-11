/**
 * Copyright 2026 Bloomberg Finance L.P. Licensed under the Apache License, Version 2.0 (the "License"); you may not use this
 * file except in compliance with the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
 * an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 */

package com.linkedin.xinfra.monitor.services;

import com.linkedin.xinfra.monitor.consumer.BaseConsumerRecord;
import com.linkedin.xinfra.monitor.consumer.KMBaseConsumer;
import com.linkedin.xinfra.monitor.producer.BaseProducerRecord;
import com.linkedin.xinfra.monitor.producer.KMBaseProducer;
import com.linkedin.xinfra.monitor.services.configs.CommonServiceConfig;
import com.linkedin.xinfra.monitor.services.configs.ConsumeServiceConfig;
import com.linkedin.xinfra.monitor.services.configs.ProduceServiceConfig;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetCommitCallback;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.SslConfigs;
import org.testng.Assert;
import org.testng.annotations.Test;


/**
 * Checks that settings from the top-level service config, such as security settings, reach every Kafka client.
 */
@Test
public class ClientConfigTest {
  private static final String TRUSTSTORE = "/etc/kafka/truststore.jks";
  private static final String OVERRIDE_TRUSTSTORE = "/etc/kafka/override-truststore.jks";

  private static Map<String, Object> serviceProps() {
    Map<String, Object> props = new HashMap<>();
    props.put("zookeeper.connect", "localhost:2181");
    props.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
    props.put(CommonServiceConfig.TOPIC_CONFIG, "client-config-test");
    props.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, TRUSTSTORE);
    return props;
  }

  @Test
  public void consumerGetsServiceConfig() throws Exception {
    Map<String, Object> props = serviceProps();
    props.put(ConsumeServiceConfig.CONSUMER_CLASS_CONFIG, CapturingConsumer.class.getName());

    new ConsumerFactoryImpl(props);

    Assert.assertEquals(CapturingConsumer.lastProps.get(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG), TRUSTSTORE);
  }

  @Test
  public void consumerPropsOverrideServiceConfig() throws Exception {
    Map<String, Object> props = serviceProps();
    props.put(ConsumeServiceConfig.CONSUMER_CLASS_CONFIG, CapturingConsumer.class.getName());
    props.put(ConsumeServiceConfig.CONSUMER_PROPS_CONFIG,
        Collections.singletonMap(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, OVERRIDE_TRUSTSTORE));

    new ConsumerFactoryImpl(props);

    Assert.assertEquals(CapturingConsumer.lastProps.get(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG),
        OVERRIDE_TRUSTSTORE);
  }

  @Test
  public void producerGetsServiceConfig() throws Exception {
    Map<String, Object> props = serviceProps();
    props.put(ProduceServiceConfig.PRODUCER_CLASS_CONFIG, CapturingProducer.class.getName());

    Properties producerProps = new ProduceService(props, "client-config-test").producerProps(props);

    Assert.assertEquals(producerProps.get(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG), TRUSTSTORE);
  }

  @Test
  public void producerPropsOverrideServiceConfig() throws Exception {
    Map<String, Object> props = serviceProps();
    props.put(ProduceServiceConfig.PRODUCER_CLASS_CONFIG, CapturingProducer.class.getName());
    props.put(ProduceServiceConfig.PRODUCER_PROPS_CONFIG,
        new HashMap<>(Collections.singletonMap(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, OVERRIDE_TRUSTSTORE)));

    Properties producerProps = new ProduceService(props, "client-config-test").producerProps(props);

    Assert.assertEquals(producerProps.get(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG),
        OVERRIDE_TRUSTSTORE);
  }

  @Test
  public void offsetCommitConsumerGetsServiceConfig() {
    Properties consumerProps = OffsetCommitServiceFactory.prepareConfigs(serviceProps(), "client-config-test");

    Assert.assertEquals(consumerProps.get(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG), TRUSTSTORE);
  }

  @Test
  public void offsetCommitConsumerPropsOverrideServiceConfig() {
    Map<String, Object> props = serviceProps();
    props.put(CommonServiceConfig.CONSUMER_PROPS_CONFIG,
        Collections.singletonMap(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, OVERRIDE_TRUSTSTORE));

    Properties consumerProps = OffsetCommitServiceFactory.prepareConfigs(props, "client-config-test");

    Assert.assertEquals(consumerProps.get(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG), OVERRIDE_TRUSTSTORE);
  }

  @Test
  public void metricsReporterProducerGetsServiceConfig() {
    Properties producerProps = KafkaMetricsReporterService.producerProps("localhost:9092", serviceProps());

    Assert.assertEquals(producerProps.get(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG), TRUSTSTORE);
    Assert.assertEquals(producerProps.get(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG), "localhost:9092");
  }

  /**
   * Producer that records the properties it was created with.
   */
  public static class CapturingProducer implements KMBaseProducer {
    static volatile Properties lastProps;

    public CapturingProducer(Properties props) {
      lastProps = props;
    }

    @Override
    public RecordMetadata send(BaseProducerRecord record, boolean sync) {
      return null;
    }

    @Override
    public void close() {
    }
  }

  /**
   * Consumer that records the properties it was created with.
   */
  public static class CapturingConsumer implements KMBaseConsumer {
    static volatile Properties lastProps;

    public CapturingConsumer(String topic, Properties props) {
      lastProps = props;
    }

    @Override
    public BaseConsumerRecord receive() {
      return null;
    }

    @Override
    public void commitAsync() {
    }

    @Override
    public void commitAsync(Map<TopicPartition, OffsetAndMetadata> offsets, OffsetCommitCallback callback) {
    }

    @Override
    public void commitAsync(OffsetCommitCallback callback) {
    }

    @Override
    public OffsetAndMetadata committed(TopicPartition tp) {
      return null;
    }

    @Override
    public void close() {
    }

    @Override
    public long lastCommitted() {
      return 0;
    }

    @Override
    public void updateLastCommit() {
    }
  }
}
