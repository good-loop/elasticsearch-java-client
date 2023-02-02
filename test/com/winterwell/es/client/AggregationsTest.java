package com.winterwell.es.client;

import java.util.Collections;
import java.util.List;
import java.util.Map;

import org.junit.BeforeClass;
import org.junit.Test;

import com.winterwell.es.ESTest;
import com.winterwell.es.client.agg.Aggregation;
import com.winterwell.es.client.agg.AggregationResults;
import com.winterwell.es.client.agg.Aggregations;
import com.winterwell.es.client.sort.KSortOrder;
import com.winterwell.es.client.sort.Sort;
import com.winterwell.utils.Dep;
import com.winterwell.utils.Printer;
import com.winterwell.utils.time.Dt;
import com.winterwell.utils.time.TUnit;

/**
 * @author daniel
 *
 */
public class AggregationsTest extends ESTest  {

	@BeforeClass
	public static void beforeClassInit() {
		BulkRequestBuilderTest brbt = new BulkRequestBuilderTest();
		List<String> ids = brbt.testBulkIndexMany2();
	}
	
	@Test
	public void testCardinality() {
		ESHttpClient es = new ESHttpClient();
		SearchRequest s = es.prepareSearch(BulkRequestBuilderTest.INDEX);
		s.setDebug(true);
		Aggregation agg = Aggregations.cardinality("approx", "name.keyword");
		s.addAggregation(agg);
		SearchResponse sr = (SearchResponse) s.get().check();
		AggregationResults ar = sr.getAggregationResults("approx");
		Printer.out(sr);
		Printer.out(ar);
		Number v = (Number) ar.getField("value");
		assert v.doubleValue() > 10 : ar;
	}

}
