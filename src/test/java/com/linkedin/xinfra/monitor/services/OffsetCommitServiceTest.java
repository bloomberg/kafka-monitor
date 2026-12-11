/**
 * Copyright 2020 LinkedIn Corp. Licensed under the Apache License, Version 2.0 (the "License"); you may not use this
 * file except in compliance with the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
 * an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 */

package com.linkedin.xinfra.monitor.services;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;


@Test
public class OffsetCommitServiceTest {

  @BeforeMethod
  private void startTest() {
    System.out.println("Started " + this.getClass().getSimpleName().toLowerCase() + ".");
  }

  @AfterMethod
  private void finishTest() {
    System.out.println("Finished " + this.getClass().getCanonicalName().toLowerCase() + ".");
  }

  @Test
  public void restartTest() throws Exception {
    Map<String, Object> props = new HashMap<>();
    props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
    props.put(ConsumerConfig.GROUP_ID_CONFIG, "restart-test");
    props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    OffsetCommitService service =
        new OffsetCommitService(new ConsumerConfig(props), "restart-test", Mockito.mock(AdminClient.class));
    Assert.assertFalse(service.isRunning());

    service.start();
    Assert.assertTrue(service.isRunning());
    service.stop();
    Assert.assertFalse(service.isRunning());
    service.awaitShutdown(1, TimeUnit.SECONDS);

    service.start();
    Assert.assertTrue(service.isRunning());
    service.stop();
    service.awaitShutdown(1, TimeUnit.SECONDS);
    Assert.assertFalse(service.isRunning());
  }

  @Test(invocationCount = 2)
  void serviceStartTest() {

    // TODO (@andrewchoi5): implement offset commit service test

  }
}

