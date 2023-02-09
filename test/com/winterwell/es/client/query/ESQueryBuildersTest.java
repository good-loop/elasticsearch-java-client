package com.winterwell.es.client.query;

import static org.junit.Assert.*;

import java.util.Arrays;

import org.junit.Test;

import com.winterwell.es.ESTest;
import com.winterwell.es.client.BulkRequestBuilderTest;
import com.winterwell.es.client.ESHttpClient;
import com.winterwell.es.client.SearchRequest;
import com.winterwell.es.client.SearchResponse;

public class ESQueryBuildersTest extends ESTest {

	@Test
	public void testTermQuery_id_fail() {
		ESHttpClient esjc = getESJC();
		SearchRequest s = esjc.prepareSearch(BulkRequestBuilderTest.INDEX);
		SearchResponse r = s.get();
		System.out.println(r.getHits());
		
		String id = (String) r.getHits().get(0).get("_id");
		System.out.println(id);
		
		SearchRequest s2 = esjc.prepareSearch(BulkRequestBuilderTest.INDEX);
		ESQueryBuilder q = ESQueryBuilders.termQuery("id", id);
		s2.setQuery(q);
		SearchResponse r2 = s2.get();
		System.out.println(r2.getHits());
		assert r2.getHits().isEmpty(); // id:x fails!
	}

	
	

	@Test
	public void testIds() {
		ESHttpClient esjc = getESJC();
		SearchRequest s = esjc.prepareSearch(BulkRequestBuilderTest.INDEX);
		SearchResponse r = s.get();
		System.out.println(r.getHits());
		
		String id = (String) r.getHits().get(0).get("_id");
		System.out.println(id);
		
		SearchRequest s2 = esjc.prepareSearch(BulkRequestBuilderTest.INDEX);
		ESQueryBuilder q = ESQueryBuilders.ids(Arrays.asList(id));
		s2.setQuery(q);
		SearchResponse r2 = s2.get();
		System.out.println(r2.getHits());
		assert ! r2.getHits().isEmpty();
	}


	@Test
	public void testTermQuery() {
		ESHttpClient esjc = getESJC();
		SearchRequest s = esjc.prepareSearch(BulkRequestBuilderTest.INDEX);
		ESQueryBuilder q = ESQueryBuilders.termQuery("name", "name1");
		s.setQuery(q);
		SearchResponse r = s.get();
		System.out.println(r.getHits());
				
		assert ! r.getHits().isEmpty();
	}

}
