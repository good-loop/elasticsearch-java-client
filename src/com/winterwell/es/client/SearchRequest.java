package com.winterwell.es.client;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import com.winterwell.es.ESUtils;
import com.winterwell.es.client.agg.Aggregation;
import com.winterwell.es.client.agg.Aggregations;
import com.winterwell.es.client.query.ESQueryBuilder;
import com.winterwell.es.client.query.ESQueryBuilders;
import com.winterwell.es.client.sort.Sort;
import com.winterwell.es.client.suggest.Suggester;
import com.winterwell.es.client.suggest.Suggesters;
import com.winterwell.utils.containers.ArrayMap;
import com.winterwell.utils.log.Log;
import com.winterwell.utils.time.Dt;
import com.winterwell.utils.time.TUnit;

/**
 * @testedby SearchRequestBuilderTest
 * @see org.SearchRequest.action.search.SearchRequestBuilder
 * @author daniel
 *
 */
public class SearchRequest extends ESHttpRequest<SearchRequest,SearchResponse> {
	
	private final String LOGTAG = "SearchRequest";
	private Double prob;

 
	/**
	 * @param excluded Can use wildcards, e.g. "*.bloat"
	 * See 
	 * https://www.elastic.co/guide/en/elasticsearch/reference/current/search-fields.html#source-filtering
	 * @return 
	 */
	public SearchRequest setResultsSourceExclude(String... excluded) {
		Map _source = (Map) body().computeIfAbsent("_source", ArrayMap::new);
		_source.put("excludes", excluded);
//		params.put("_source_excludes", StrUtils.join(excluded, ","));
		return this;
	}
	
	/**
	 * @param included Can use wildcards, e.g. "*.bloat"
	 * 	 * https://www.elastic.co/guide/en/elasticsearch/reference/current/search-fields.html#source-filtering
	 * @return 
	 */
	public SearchRequest setResultsSourceInclude(String... included) {
		Map _source = (Map) body().computeIfAbsent("_source", ArrayMap::new);
		_source.put("includes", included);
		return this;
	}


	public SearchRequest(ESHttpClient hClient) {
		super(hClient, "_search");
		// what method is it?? probably post for the body 
	}


    /**
     * The document types to execute the search against. Defaults to be executed against
     * all types.
     */
	public SearchRequest setTypes(String... types) {
		assert types.length==1 : "TODO";
		setType(types[0]);
		return this;
	}


//	/**
//	 * See https://www.elastic.co/guide/en/elasticsearch/reference/current/search-request-search-type.html
//	 * @param searchType
//	 * @return
//	 */
//	public SearchRequestBuilder setSearchType(SearchType searchType) {
//		return setSearchType(searchType.toString().toLowerCase());
//	}
	
	/**
	 * See https://www.elastic.co/guide/en/elasticsearch/reference/current/search-request-search-type.html
	 * @param searchType e.g. "scan" (although that was deprecated in 2.1)
	 * @return
	 */
	public SearchRequest setSearchType(String searchType) {
		params.put("search_type", searchType);
		return this;
	}

	/**
	 * Best practice: Use this to set the query. / filter.
	 * See AppUtils.makeESFilterFromSearchQuery()
	 * @param qb Cannot be modified afterwards.
	 * @return
	 */
	public SearchRequest setQuery(ESQueryBuilder qb) {
		return setQuery(qb.toJson2());
	}
	/**
	 * Convenience method for building up AND queries.
	 * This will set the query if null, or combine with bool-query *must* if not null.
	 * 
	 * @see #setQuery(ESQueryBuilder)
	 * 
	 * @param qb
	 * @return 
	 */
	public SearchRequest addQuery(ESQueryBuilder qb) {
		Map query = (Map) body().get("query");
		if (query==null) {
			setQuery(qb);
			return this;
		}
		// Add to it
		// Is it a boolean?
//		String qtype = (String) Containers.first(query.keySet());
//		if (qtype != "bool") {
			ESQueryBuilder qand = ESQueryBuilders.must(query, qb);
			setQuery(qand.toJson2());
//		} else {
			// TODO merge!			
//		}
		return this;
	}
	

	public SearchRequest setQuery(Map queryJson) {
		body().put("query", queryJson);
		return this;
	}
	
	/**
	 * See https://www.elastic.co/guide/en/elasticsearch/reference/7.9/paginate-search-results.html
	 * @param from Page through to this result as the 1st result. 
	 * Warning: under normal settings, size + from must be under 10,000.
	 * Use `search_after` or `scroll` for larger data sets.
	 * @return
	 */
	public SearchRequest setFrom(int from) {
		params.put("from", from);
		return this;
	}
	/**
	 * How many results to fetch. The default is 10.
	 * Important: If this is used in a scroll -- this is the *batch size*!
	 * @param n 
	 * @return this
	 */
	public SearchRequest setSize(int n) {
		params.put("size", n);
		return this;
	}
	
	/**
	 * Which shard to handle the request. 
	 * See https://www.elastic.co/guide/en/elasticsearch/reference/current/search-shard-routing.html#shard-and-node-preference
	 * "We recommend using a unique preference string, 
	 * such as a user name or web session ID. This string cannot start with a _."
	 * @param shard 
	 */
	public SearchRequest setPreference(String shard) {
		params.put("preference", shard);
		return this;
	}

	public SearchRequest addSort(Sort sort) {
		// type Map (normal) | String (ScoreSort)
		List sorts = (List) body().get("sort");
		if (sorts==null) {
			sorts = new ArrayList();
			body().put("sort", sorts);
		}		
		sorts.add(sort.toJson2());
		return this;
	}
	
	/**
	 * Really just an aide-memoire for {@link #addSort(Sort)}.
	 * Differs in that being a `set` it will overwrite any existing value.
	 * @param sort
	 */
	public SearchRequest setSort(Sort sort) {
		List<Map> sorts = (List) body().get("sort");
		if (sorts!=null) {
			sorts.clear();
		}
		return addSort(sort);		

	}
	
	/**
	 * How long to keep scroll resources open between requests.
	 * NB: Scroll is typically used with setSort("_doc");
	 * 
	 * @link https://www.elastic.co/guide/en/elasticsearch/reference/current/search-request-scroll.html
	 * @param keepAlive
	 * @see SearchScrollRequest
	 */
	public void setScroll(Dt keepAlive) {
		int s = (int) keepAlive.convertTo(TUnit.SECOND).getValue();
		params.put("scroll", s+"s");
	}


	/**
	 * See {@link Aggregations}
	 * Note: If you only want the aggregation results and not the documents, set size-0 with {@link #setSize(int)}.
	 * @return this
	 */
	public SearchRequest addAggregation(Aggregation dh) {
		// NB: This is copy pasta Aggregation.subAggregation()
		Map sorts = (Map) body().get("aggs");
		
//		// You were not supposed to add aggregation after turning on random sampling, but here it will handle it anyway
//		Map<String, ?> sampling = (Map<String, ?>) body().get("aggregations");
//		if (sampling != null) {
//			sorts = (Map<String, ?>) ((Map<String, ?>) body().get("aggregations")).get("sampling");
//		}
		
		if (sorts==null) {
			sorts = new ArrayMap();
			body.put("aggs", sorts);
		}
		// e.g.      "grades_stats" : { "stats" : { "field" : "grade" } }
		Object noOld = sorts.put(dh.name, dh);
		// safety check
		if (noOld != null) {
			if (noOld==dh) {
				Log.w("search", "2x aggregation "+dh.name);
			} else {
				throw new IllegalStateException("Duplicate named aggregations: "+dh.name+" "+noOld+" vs "+dh);
			}
		}
		return this;		
	}
	
	/**
	 * @deprecated random sampling should use {@link Aggregations#random(String, double, Aggregation)}
	 * There's no need for duplicate code in SearchRequest
	 * 
	 * @param prob2
	 * @return
	 */
	public SearchRequest enableRandomSampling(Double prob2) {
		Map sorts = (Map) body().get("aggs");
		if (sorts == null) {
			Log.d(LOGTAG, "no aggregation for random sampling to enable");
			return this;
		}
		if (sorts.get("sampling") != null) {
			Log.d(LOGTAG, "already had random sampling aggregations");
			return this;
		}
		body.put("aggs", new ArrayMap("sampling",
				new ArrayMap("random_sampler", new ArrayMap<String, Double>("probability", prob2), "aggs", sorts)));
		return this;
	}
	
	/**
	 * See {@link Suggesters}
	 * @return this
	 */
	public SearchRequest addSuggester(Suggester suggester) {
		// NB: This is copy pasta Aggregation.subAggregation()
		Map sorts = (Map) body().get("suggest");
		if (sorts==null) {
			sorts = new ArrayMap();
			body.put("suggest", sorts);
		}
		sorts.put(suggester.name, suggester); //.toJson2()); // TODO support late json conversion
		// but caused a bug -- why is this behaving differently to Aggregation??
		return this;		
	}
	
	/**
	 * 
	 * @return Can be null (unset => 10)
	 */
	public Integer getSize() {
		Number n = (Number) params.get("size");
		return n==null? null : n.intValue();
	}

	/**
	 * e.g. see https://www.elastic.co/guide/en/elasticsearch/reference/current/search-aggregations-bucket-datehistogram-aggregation.html#date-histogram-aggregate-scripts
	 * @param runtimeField
	 * @param fieldDef {script, type}
	 * @return
	 */
	public SearchRequest addRuntimeMapping(String runtimeField, Map fieldDef) {
		Map sorts = (Map) body().get("runtime_mappings");
		if (sorts==null) {
			sorts = new ArrayMap();
			body.put("runtime_mappings", sorts);
		}
		sorts.put(runtimeField, fieldDef);
		return this;
	}

	/**
	 * Gives more efficiency if paging.
	 * See https://www.elastic.co/guide/en/elasticsearch/reference/8.3/paginate-search-results.html
	 * @param b
	 */
	public void setTrackTotalHits(boolean b) {
		body().put("track_total_hits", b);		
	}

	/**
	 * This must be used with a sort.
	 * 
	 * See https://www.elastic.co/guide/en/elasticsearch/reference/8.3/paginate-search-results.html
	 * @param sa the sort values from the last hist returned in the previous page of search results
	 */
	public void setSearchAfter(List sa) {
		if (sa==null) { // odd, but OK
			body().remove("search_after");
			return;
		}
		body().put("search_after", sa);
	}

	public void setPointInTime(String pit, Dt keepAlive) {
		setIndices(); // no index
		String ka = ESUtils.dtToString(keepAlive);
		body().put("pit", new ArrayMap(
			"id", pit,
			"keep_alive", ka
		));
	}
	
	
}
