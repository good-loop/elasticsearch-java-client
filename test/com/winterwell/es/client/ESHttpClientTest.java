package com.winterwell.es.client;

import static org.junit.Assert.*;

import org.junit.Test;

public class ESHttpClientTest {

	@Test
	public void testGetESVersion() {
		ESHttpClient esjc = new ESHttpClient(new ESConfig());
		String v = esjc.getESVersion();
		System.out.println(v);
		assert esjc.config.esVersion > 0;
	}

}
