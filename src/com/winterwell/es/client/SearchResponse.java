package com.winterwell.es.client;

import java.util.List;
import java.util.Map;

import com.winterwell.es.client.agg.AggregationResults;
import com.winterwell.web.WebEx;

public interface SearchResponse extends IESResponse {

	/**
	 * @return List of hits, which are wrapper objects around a _source document.
	 * Uses {@link #getParsedJson()} which runs results through gson. So usually each hit wraps a POJO.
	 * 
	 * @throws WebEx if the search failed.
	 * 
	 * @see #getSearchResults() getSearchResults unwraps the hits but does not convert them.
	 */
	List<Map> getHits();

	Map getFacets();

	
	
	/**
	 * The initial search request and each subsequent scroll request returns a new scroll_id.
	 * <b>Only the most recent scroll_id should be used.</b>
	 * @return the new scroll_id for the next request
	 */
	String getScrollId();

	/**
	 * @return the total possible number results which could be returned for query (sometimes capped!), 
	 * not necessarily the amount which WILL be returned (See ResultsPerPage)
	 * 
	 */
	Long getTotal();

	Map getAggregations();

	/**
	 * Like {@link #getHits()} then get _source, but without any gson to-POJO conversion.
	 * @return list of documents
	 * @see #getSearchResults(Class)
	 */
	List<Map<String,Object>> getSearchResults();
	
	<X> List<X> getSearchResults(Class<? extends X> klass);

	AggregationResults getAggregationResults(String name);

	/**
	 * @param name the Suggester's name
	 * @return similar to {@link #getHits()}, _source gives the documents
	 */
	List<Map> getSuggesterHits(String name);

	<X> List<ESHit<X>> getHits(Class<? extends X> type);

	/**
	 * @return values to use to page through the search. This needs a sort -- null otherwise.
	 */
	List getSearchAfter();

	String getPointInTime();
	
	Double getTook(); 

}
