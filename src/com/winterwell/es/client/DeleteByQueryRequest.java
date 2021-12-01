package com.winterwell.es.client;

import java.util.Map;

import com.winterwell.es.client.query.ESQueryBuilder;

/**
 * 
 * @see org.DeleteByQueryRequest.action.deletebyquery.DeleteByQueryRequestBuilder
 * @author daniel
 * @testedby {@link DeleteByQueryRequestTest}
 */
public class DeleteByQueryRequest extends ESHttpRequest<DeleteByQueryRequest,IESResponse> {


	public DeleteByQueryRequest(ESHttpClient hClient, String index) {
		super(hClient, "_delete_by_query");
		method = "POST";
		setIndex(index);
	}
	
	public DeleteByQueryRequest setFrom(int i) {
		params.put("from", i);
		return this;
	}
	

	/**
	 * Best practice: Use this to set the query. / filter.
	 * @param qb Cannot be modified afterwards.
	 * @return
	 */
	public DeleteByQueryRequest setQuery(ESQueryBuilder qb) {
		return setQuery(qb.toJson2());
	}

	public DeleteByQueryRequest setQuery(Map queryJson) {
		body().put("query", queryJson);
		return this;
	}
	
}
