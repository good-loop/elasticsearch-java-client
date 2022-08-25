package com.winterwell.es.client;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import org.junit.BeforeClass;
import org.junit.Test;

import com.winterwell.es.ESTest;
import com.winterwell.es.client.query.ESQueryBuilders;
import com.winterwell.es.client.sort.KSortOrder;
import com.winterwell.es.client.sort.Sort;
import com.winterwell.utils.Dep;
import com.winterwell.utils.containers.Containers;
import com.winterwell.utils.time.Dt;
import com.winterwell.utils.time.TUnit;

public class SearchRequestTest extends ESTest  {

	@BeforeClass
	public static void beforeClassInit() {
		BulkRequestBuilderTest brbt = new BulkRequestBuilderTest();
		List<String> ids = brbt.testBulkIndexMany2();
	}

//	@Test I think this is some BS Elastic custom extra
//	public void testQueryWithSettings() {
//		String index = BulkRequestBuilderTest.INDEX;
//		SearchRequest sr = getESJC().prepareSearch(index);
//		sr.setDebug(true);
//		sr.setSearchFields(Arrays.asList("name"));
//		sr.setQuery(ESQueryBuilders.simpleQueryStringQuery("name1"));
//		SearchResponse res = sr.get();
//		List<Map> hits = res.getHits();
//		System.out.println(hits);
//	}
	
	@Test
	public void testSetSize() {
		String index = BulkRequestBuilderTest.INDEX;
		// now search
		ESHttpClient esc = Dep.get(ESHttpClient.class);
		SearchRequest s = esc.prepareSearch(index);
		s.setSize(6);
		List<Map> hits = s.get().getHits();
		assert hits.size() == 6 : hits.size();
	}

	@Test
	public void testSearchAfter() {
		String index = "datalog.gl"; //BulkRequestBuilderTest.INDEX;
		// now search
		ESHttpClient esc = Dep.get(ESHttpClient.class);
		SearchRequest s = esc.prepareSearch(index);
		int n = 2;
		s.setSize(n);
		Sort sort = new Sort("time", KSortOrder.desc);
		//		s.setSort(Sort._SHARD_DOC);
		s.setSort(sort);
		SearchResponse sr = s.get();
		List<Map> hits = sr.getHits();
		assert hits.size() == n : hits.size();
		
		List sa = sr.getSearchAfter();
		assert sa != null;
		SearchRequest s2 = esc.prepareSearch(index);
		s2.setSize(n);
//		s2.setSort(Sort._SHARD_DOC);
		s2.setSort(sort);
		s2.setSearchAfter(sa);
		SearchResponse sr2 = s2.get();
		List<Map> hits2 = sr2.getHits();		
		assert Collections.disjoint(hits, hits2) : hits.retainAll(hits2);
		assert hits2.size() > 0 : hits2.size();
	}
	

	@Test
	public void testSearchAfter_PIT() {
		String index = "datalog.gl"; //BulkRequestBuilderTest.INDEX;
		// now search
		ESHttpClient esc = Dep.get(ESHttpClient.class);
		esc.debug = true;
		Dt keep_alive = new Dt(5, TUnit.MINUTE);
		String pit = esc.getPointInTime(index, keep_alive);
		SearchRequest s = esc.prepareSearch(index);
		s.setPointInTime(pit, keep_alive);
		int n = 2;
		s.setSize(n);
		Sort sort = Sort._SHARD_DOC;		
		s.setSort(sort);
		s.setDebug(true);
		SearchResponse sr = s.get();
		List<Map> hits = sr.getHits();
//		assert hits.size() == n : hits.size();
		
		List sa = sr.getSearchAfter();
		assert sa != null;
		String pit2 = sr.getPointInTime();
		
		SearchRequest s2 = esc.prepareSearch(index);
		s2.setPointInTime(pit2, keep_alive);
		s2.setSize(n);
		s2.setSort(sort);
		s2.setSearchAfter(sa);
		s2.setDebug(true);
		SearchResponse sr2 = s2.get();
		List<Map> hits2 = sr2.getHits();		
		assert Collections.disjoint(hits, hits2) : hits.retainAll(hits2);
		assert hits2.size() > 0 : hits2.size();
				
		esc.closePointInTime(sr2.getPointInTime());
	}
	

}
