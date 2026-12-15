/**
 * Copyright 2026 Bloomberg Finance L.P. Licensed under the Apache License, Version 2.0 (the "License"); you may not use
 * this file except in compliance with the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
 * an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 */

package com.linkedin.xinfra.monitor.services;

import com.timgroup.statsd.StatsDClient;
import org.mockito.Mockito;
import org.testng.annotations.Test;


@Test
public class StatsdMetricsReporterServiceTest {

  @Test
  public void keepsFractionOfGauge() {
    StatsDClient client = Mockito.mock(StatsDClient.class);

    StatsdMetricsReporterService.recordGauge(client, "produce-availability-avg", 0.75);

    Mockito.verify(client).recordGaugeValue("produce-availability-avg", 0.75);
  }

  @Test
  public void skipsValuesThatAreNotFinite() {
    StatsDClient client = Mockito.mock(StatsDClient.class);

    StatsdMetricsReporterService.recordGauge(client, "records-delay-ms-avg", Double.NaN);
    StatsdMetricsReporterService.recordGauge(client, "records-delay-ms-max", Double.NEGATIVE_INFINITY);

    Mockito.verifyNoInteractions(client);
  }
}
