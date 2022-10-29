package com.winterwell.es.client.admin;

import org.junit.Test;

import com.winterwell.es.ESTest;
import com.winterwell.es.client.ESHttpClient;
import com.winterwell.utils.Printer;

public class IndicesAdminClientTest extends ESTest {

	@Test
	public void testStats() {
		ESHttpClient esjc = getESJC();
		
		IndicesAdminClient iac = esjc.admin().indices();
		StatsRequest stats = iac.stats("datalog.gl.all");
		stats.setDebug(true);
		StatsResponse sr = stats.get();
		Printer.out(sr);
		long n = sr.getTotalDocsCount();
		assert n > 0 : n;
	}
	

	@Test
	public void testCheckConnection() {
		ESHttpClient esjc = getESJC();
		esjc.checkConnection();
	}

}
