package com.winterwell.es.client.query;

import java.util.ArrayList;
import java.util.List;

import com.winterwell.utils.ReflectionUtils;
import com.winterwell.utils.containers.ArrayMap;
import com.winterwell.utils.log.Log;

/**
 * See https://www.elastic.co/guide/en/elasticsearch/reference/6.2/query-dsl-bool-query.html
 * @author daniel
 *
 */
public class BoolQueryBuilder extends ESQueryBuilder {

	private static final String must = "must";
	private static final String filter = "filter";

	public BoolQueryBuilder() {
		super(new ArrayMap("bool", new ArrayMap()));		
	}
	
	/**
	 * aka OR
	 * @param q
	 * @return this
	 */
	public BoolQueryBuilder should(ESQueryBuilder q) {
		add("should", q);
		return this;
	}
	
	/**
	 * Add an extra condition
	 * @param cond
	 * @param q NB: This will get converted to json here and now. It cannot then be modified.
	 */
	private void add(String cond, ESQueryBuilder q) {
		lockCheck();
		// check for adding non clauses
		if (q instanceof BoolQueryBuilder && ((BoolQueryBuilder) q).isEmpty()) {
			Log.w("ES.bool", "Added non-clause to "+this+" "+ReflectionUtils.getSomeStack(8));
		}
		List qs = (List) props.get(cond);
		if (qs==null) {
			qs = new ArrayList();		
			props.put(cond, qs);
		}
		// add in json form to avoid mysterious serialisation bugs later
		qs.add(q.toJson2());
	}	

	/**
	 * 
	 * @param q
	 * @return
	 * @see #filter(ESQueryBuilder)
	 */
	public BoolQueryBuilder must(ESQueryBuilder q) {
		// we'd like to avoid pointless wrapping of boolquerybuilders
		// -- but we can't do that in here
		// 'cos e.g. must(a or b).must(c) would end up as should(a or b).must(c)
		// if we don't wrap that first or.
		// if (q instanceof BoolQueryBuilder) {
//			// avoid pointless wrapping
//			if (props.isEmpty()) {
//				// add to this bool anyway, 'cos the user might not catch the return object
//				ESQueryBuilder q2 = q.clone(); // clone to avoid locking q ??shouldn't we lock it?
//				add(must, q2);
//				// but return the unwrapped original - hopefully they'll use that
//				return (BoolQueryBuilder) q;
//			}			
//		}
		add(must, q);
		return this;
	}
	
	public BoolQueryBuilder mustNot(ESQueryBuilder q) {
		add("must_not", q);
		return this;
	}
	/**
	 * Like must but (a) faster, and (b) does not contribute to scoring and ranking of results.
	 * 
	 * The clause (query) must appear in matching documents. 
	 * Filter clauses are executed in filter context, meaning that scoring is ignored and clauses are considered for caching.
	 * https://www.elastic.co/guide/en/elasticsearch/reference/current/query-filter-context.html
	 * 
	 * @param q
	 * @return
	 */
	public BoolQueryBuilder filter(ESQueryBuilder q) {
		add(filter, q);
		return this;
	}

	public BoolQueryBuilder minimumNumberShouldMatch(int n) {
		lockCheck();
		props.put("minimum_should_match", n);
		return this;
	}

	public boolean isEmpty() {
		return props.isEmpty();
	}

}
