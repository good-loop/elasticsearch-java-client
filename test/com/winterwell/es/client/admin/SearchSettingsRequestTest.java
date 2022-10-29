package com.winterwell.es.client.admin;

import com.winterwell.es.ESTest;
import com.winterwell.es.client.ESHttpClient;
import com.winterwell.es.client.IESResponse;

public class SearchSettingsRequestTest extends ESTest {
	
//	@Test TODO
	public void testSearchSettingsShow() {
		String idx = new PutMappingRequestTest().makeRandomIndexWithMapping();
		ESHttpClient esjc = getESJC();		
		SearchSettingsRequest ssr = new SearchSettingsRequest(esjc, idx);
		IESResponse r = ssr.get().check();
		System.out.println(r);
	}

}
