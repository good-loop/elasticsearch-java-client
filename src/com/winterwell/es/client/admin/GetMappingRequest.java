package com.winterwell.es.client.admin;

import com.winterwell.es.ESType;
import com.winterwell.es.client.ESHttpClient;
import com.winterwell.es.client.ESHttpRequest;
import com.winterwell.es.client.IESResponse;

/**
 * Ref: https://www.elastic.co/guide/en/elasticsearch/reference/current/indices-get-mapping.html
 * @author daniel
 * @testedby PutMappingRequestTest
 */
public class GetMappingRequest extends ESHttpRequest<GetMappingRequest,IESResponse> {
	
	
	public GetMappingRequest(ESHttpClient hClient, String idx) {
		super(hClient, "_mapping");
		setIndex(idx);
		method = "GET";
	}

}
