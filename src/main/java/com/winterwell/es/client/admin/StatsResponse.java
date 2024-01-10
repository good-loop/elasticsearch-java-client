package com.winterwell.es.client.admin;

import java.util.Map;

import com.winterwell.es.client.ESHttpResponse;
import com.winterwell.utils.web.SimpleJson;

public class StatsResponse extends ESHttpResponse {

	public StatsResponse(ESHttpResponse response) {
		super(response);
	}

	public Map<String,Map> getIndices() {
		return (Map) getParsedJson().get("indices");
	}
	
	public long getTotalDocsCount() {
		Number dc = SimpleJson.get(getJsonMap(), "_all", "total", "docs", "count");		
		return dc.longValue();
	}
}
