package com.winterwell.es.client.query;

import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

import com.winterwell.utils.MathUtils;
import com.winterwell.utils.containers.ArrayMap;
import com.winterwell.utils.containers.Containers;
import com.winterwell.utils.log.Log;
import com.winterwell.utils.time.Time;
import com.winterwell.utils.time.TimeUtils;

/**
 * Convenience utils
 * @author daniel
 *
 */
public class ESQueryBuilders {

	/**
	 * Convenience for a shared value that indicates unset/undefined. This is NOT part of the ElasticSearch API itself.
	 */
	public static final String UNSET = "unset";

	/**
	 * Convenience for a shared value that indicates any value but not unset/undefined. This is NOT part of the ElasticSearch API itself.
	 */
	public static final String ANY = "any";
	
	/**
	 * https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-match-all-query.html
	 * @return
	 */
	public static ESQueryBuilder match_all() {
		return new ESQueryBuilder(new ArrayMap("match_all", new ArrayMap()));
	}
	
	/**
	 * https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-match-all-query.html
	 * @return
	 */
	public static ESQueryBuilder match_none() {
		return new ESQueryBuilder(new ArrayMap("match_none", new ArrayMap()));
	}
	
	/**
	 * Common code for MUST and SHOULD boolean queries
	 */
	static ESQueryBuilder mustOrShould(String operator, Object... queries) {
		// filter out nulls
		List queryList = Containers.filterNulls(Arrays.asList(queries));
		if (queryList.isEmpty()) {
			return null;
		}
		// standardise
		List<ESQueryBuilder> esqs = Containers.apply(queryList, ESQueryBuilder::make);
		// just one?
		if (queryList.size() == 1) {
			return esqs.get(0);
		}
		// combine
		List<Map> maps = Containers.apply(esqs, esq -> esq.toJson2());
		Map must = new ArrayMap("bool", new ArrayMap(operator, maps));
		return new ESQueryBuilder(must);
	}
	
	/**
	 * Combine several ES queries via bool.must (i.e. AND).
	 * @param queries Can be Maps, QueryBuilder objects, or ESQueryBuilder objects. Can contain nulls.
	 * If there is a single non-null query, the same query will be returned (i.e. no superfluous bool wrapper is added).
	 * @return and all the input queries. null if all inputs were null.
	 */
	public static ESQueryBuilder must(Object... queries) {
		return mustOrShould("must", queries);
	}
	
	/**
	 * Combine several ES queries via bool.should (i.e. OR).
	 * @param queries Can be Maps, QueryBuilder objects, or ESQueryBuilder objects. Can contain nulls.
	 * If there is a single non-null query, the same query will be returned (i.e. no superfluous bool wrapper is added).
	 * @return and all the input queries. null if all inputs were null.
	 */
	public static ESQueryBuilder should(Object... queries) {
		return mustOrShould("should", queries);
	}
	
	/**
	 * Find exact term matches. 
	 * 
	 * Note: When querying full text fields, use the match query instead, which understands how the field has been analyzed.
	 * 
	 * https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-term-query.html
	 * @param field
	 * @param value
	 * @return
	 * @see #matchQuery(String, Object)
	 */
	public static ESQueryBuilder termQuery(String field, Object value) {
		return termQuery(field, value, null);
	}
	
	/**
	 * Find exact term matches.
	 *
	 * Note: When querying full text fields, use the match query instead, which understands how the field has been analyzed.
	 *
	 * https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-term-query.html
	 * @param field
	 * @param value
	 * @param boost - Optional. (0,infinity) Floating point number used to decrease or increase the relevance scores of a query. You can use the
	 *  boost parameter to adjust relevance scores for searches containing two or more queries. Boost values are relative to
	 *  the default value of 1.0. A boost value between 0 and 1.0 decreases the relevance score. A value greater than 1.0
	 *  increases the relevance score.
	 * @return
	 */
	public static ESQueryBuilder termQuery(String field, Object value, Double boost) {
		if ("id".equals(field)) {
			Log.e("ESQueryBuilder", "id:"+value+" should use ids query not termQuery "
					+"(this query will work in Portal but return no results in DataLog)");
			// TODO https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-ids-query.html
		}
		Map termValue;
		if (boost==null) {
			termValue = new ArrayMap(field, value);
		} else {
			if (boost <= 0) { // Should we throw an exception? No, it's not actually an error (though it suggests an error elsewhere) 
				Log.e("ES", "termQuery Boost "+boost+" makes clause meaningless: "+field+"="+value);
			}
			termValue = new ArrayMap(field, new ArrayMap(
				"value", value,
				"boost", boost
			));			
		}		
		Map must = new ArrayMap("term", termValue);
		return new ESQueryBuilder(must);
	}

	/**
	 * match or multi_match with all fields
	 * https://www.elastic.co/guide/en/elasticsearch/reference/6.2/query-dsl-match-query.html
	 */
	public static ESQueryBuilder matchQuery(String field, Object value) {
		if (field == null) {
			Log.w("ESQueryBuilder", "old use of optionalField=null => all. Switch to matchQueryAllFields()");
			return matchQueryAllFields(value.toString());
		}
		Map must = new ArrayMap("match", new ArrayMap(field, value));
		return new ESQueryBuilder(must);
	}

	/**
	 * multi_match with all fields
	 * https://www.elastic.co/guide/en/elasticsearch/reference/6.2/query-dsl-match-query.html
	 */
	public static ESQueryBuilder matchQueryAllFields(String value) {
		return matchQuery(Arrays.asList("*"), value);
	}
	
	/**
	 * multi_match with a set of fields.
	 * 
	 * Can switch to match for a single field.
	 * 
	 * https://www.elastic.co/guide/en/elasticsearch/reference/6.2/query-dsl-match-query.html
	 */
	public static ESQueryBuilder matchQuery(Collection<String> fields, Object value) {
		if (fields.size() == 1) {
			return matchQuery(Containers.only(fields), value);
		}
		Map must = new ArrayMap("multi_match", new ArrayMap(
				"query", value,
				"fields", fields
			));
		return new ESQueryBuilder(must);		
	}
	
	/**
	 * @deprecated Prefer explicit start/end handling
	 * 
	 * Includes upper and lower
	 * @param field
	 * @param start NB: older than WELL_OLD=1900 is ignored
	 * @param end NB: beyond WELL_FUTURE=3000AD is ignored
	 * @return
	 */
	public static ESQueryBuilder dateRangeQuery(String field, Time start, Time end) {
		return dateRangeQuery(field, start, true, end, true); // include start & end was the original behaviour -- so be careful if changing that!
	}
	
	/**
	 * 
	 * @param field
	 * @param start NB: older than WELL_OLD=1900 is ignored
	 * @param includeStart Suggested value: true (see below)
	 * @param end NB: beyond WELL_FUTURE=3000AD is ignored
	 * @param end Suggested value: false 
	 * With [inc-start:true, inc-end:false) a series of date range queries will exactly cover the data.
	 * @param includeEnd
	 * @return
	 */
	public static ESQueryBuilder dateRangeQuery(String field, Time start, boolean includeStart, Time end, boolean includeEnd) {
		assert field != null;
		if (start==null && end==null) throw new NullPointerException("Must provide one of start/end");
		if (start !=null && end !=null && ! end.isAfter(start)) {
			throw new IllegalArgumentException("Empty range :"+start+" to "+end);
		}
		Map rq = new ArrayMap();
		if (start!=null && start.isAfter(TimeUtils.WELL_OLD)) {
			rq.put("from", start.toISOString());
			rq.put("include_lower", includeStart);
		}
		if (end!=null && end.isBefore(TimeUtils.WELL_FUTURE)) {
			rq.put("to", end.toISOString());
			rq.put("include_upper", includeEnd);
		}
		Map must = new ArrayMap("range", 
				new ArrayMap(field, rq));
		return new ESQueryBuilder(must);
	}

	public static BoolQueryBuilder boolQuery() {
		return new BoolQueryBuilder();
	}

	/**
	 * 
	 * Note: to test for a missing field, use this inside {@link BoolQueryBuilder#mustNot(ESQueryBuilder)}
	 * 
	 * https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-range-query.html
	 * 
	 * @param field
	 * @return true if one or more non-null values are present for this field
	 */
	public static ESQueryBuilder existsQuery(String field) {
		Map must = new ArrayMap("exists", new ArrayMap("field", field));
		return new ESQueryBuilder(must);
	}

	/**
	 * @param field
	 * @param min > this Can be null if max is set.
	 * @param max < this Can be null if min is set.
	 * @param inclusive If true, use <= and >=.
	 * @return
	 */
	public static ESQueryBuilder rangeQuery(String field, Number min, Number max, boolean inclusive) {
		assert field != null;
		if (min==null && max==null) throw new NullPointerException("Must provide one of min/max");
		if (min !=null && max !=null && MathUtils.compare(min, max) != -1) {
			throw new IllegalArgumentException("Empty range for "+field+": "+min+" to "+max);
		}
		Map rq = new ArrayMap();
		if (min!=null) {
			rq.put(inclusive? "gte" : "gt", min);
		}
		if (max!=null) {
			rq.put(inclusive? "lte" : "lt", max);
		}
		Map must = new ArrayMap("range", 
				new ArrayMap(field, rq));
		return new ESQueryBuilder(must);
	}

	public static MoreLikeThisQueryBuilder similar(String like, List<String> fields) {		    
		return new MoreLikeThisQueryBuilder(like).setFields(fields);
	}

	/**
	 * // Is this the best for keywords??
	 * https://www.elastic.co/guide/en/elasticsearch/reference/6.2/query-dsl-simple-query-string-query.html
	 * @param q
	 * @return
	 */
	public static ESQueryBuilder simpleQueryStringQuery(String q) {
		Map must = new ArrayMap("simple_query_string", new ArrayMap(
				"query", q,
				"default_operator", "and"));
		return new ESQueryBuilder(must);		
	}

	/**
	 * See https://www.elastic.co/guide/en/elasticsearch/reference/7.5/query-dsl-prefix-query.html
	 * Index setup can speed these up!
	 * 
	 * @param field
	 * @param prefix
	 * @return
	 */
	public static ESQueryBuilder prefixQuery(String field, String prefix) {
		Map qmap = new ArrayMap("prefix", new ArrayMap(field, prefix));
		return new ESQueryBuilder(qmap);
	}

	/**
	 * See https://www.elastic.co/guide/en/elasticsearch/reference/7.9/query-dsl-match-query-phrase.html
	 *
	 * @param phrase
	 */
	// TODO when is this better? are there performance trade-offs? https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-combined-fields-query.html
	public static ESQueryBuilder matchPhrase(String phrase) {
		Map qmap = new ArrayMap("match_phrase", new ArrayMap("message", phrase));
		return new ESQueryBuilder(qmap);
	}

	/**
	 * See
	 * https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-regexp-query.html
	 * @param regex 
	 * @return
	 */
	public static ESQueryBuilder regexp(String field, String regex) {
//		e.g. "regexp": {
//		      "user.id": {
//		        "value": "k.*y",
//		      }
//		    }
		Map qmap = new ArrayMap("regexp", new ArrayMap(field, new ArrayMap(
			"value", regex
		)));
		return new ESQueryBuilder(qmap);
	}

	/**
	 * See
	 * https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-regexp-query.html
	 * @param regex
	 * @return
	 */
	public static ESQueryBuilder regexp(String field, Pattern regex) {
//		e.g. "regexp": {
//		      "user.id": {
//		        "value": "k.*y",
//		        "flags": "ALL",
//		        "case_insensitive": true,
//		      }
//		    }
		int ci = regex.flags() & Pattern.CASE_INSENSITIVE;
		Map qmap = new ArrayMap("regexp", new ArrayMap(field, new ArrayMap(
			"value", regex.pattern(),
			"case_insensitive", ci
		)));
		return new ESQueryBuilder(qmap);
	}

	/**
	 * https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-ids-query.html
	 * @param asList
	 * @return
	 */
	public static ESQueryBuilder ids(Collection<String> ids) {
		Map termValue = new ArrayMap("ids", new ArrayMap(
				"values", ids
			));			
		return new ESQueryBuilder(termValue);
	}
	
	/**
	 * See
	 * https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-wildcard-query.html
	 * @param value 
	 * @return
	 */
	public static ESQueryBuilder wildcard(String field, String value) {
		Map qmap = new ArrayMap("wildcard", new ArrayMap(field, new ArrayMap(
			"value", value
		)));
		return new ESQueryBuilder(qmap);
	}
}
