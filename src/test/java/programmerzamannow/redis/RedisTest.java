package programmerzamannow.redis;

import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.cache.Cache;
import org.springframework.cache.CacheManager;
import org.springframework.dao.DataAccessException;
import org.springframework.data.geo.*;
import org.springframework.data.redis.RedisSystemException;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.connection.RedisGeoCommands;
import org.springframework.data.redis.connection.stream.Consumer;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.connection.stream.StreamOffset;
import org.springframework.data.redis.core.*;
import org.springframework.data.redis.support.collections.DefaultRedisMap;
import org.springframework.data.redis.support.collections.RedisList;
import org.springframework.data.redis.support.collections.RedisSet;
import org.springframework.data.redis.support.collections.RedisZSet;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static org.hamcrest.MatcherAssert.*;
import static org.hamcrest.Matchers.*;
import static org.mockito.Mockito.*;

@SpringBootTest
public class RedisTest {

	@Autowired
	private StringRedisTemplate redisTemplate;

	@Autowired
	private ProductRepository productRepository;

	@Autowired
	private CacheManager cacheManager;

	@Autowired
	private ProductService productService;

	@Test
	void redisTemplate() {
		assertNotNull(redisTemplate);
	}

	@Test
	void string() throws InterruptedException {
		ValueOperations<String, String> operations = redisTemplate.opsForValue();

		operations.set("name", "Andre", Duration.ofSeconds(2));
		assertEquals("Andre", operations.get("name"));

		Thread.sleep(Duration.ofSeconds(3));
		assertNull(operations.get("name"));
	}

	@Test
	void list() {
		ListOperations<String, String> operations = redisTemplate.opsForList();
		operations.rightPush("names", "Andre");
		operations.rightPush("names", "Pernando");
		operations.rightPush("names", "Hutabarat");

		assertEquals("Andre", operations.leftPop("names"));
		assertEquals("Pernando", operations.leftPop("names"));
		assertEquals("Hutabarat", operations.leftPop("names"));

	}

	@Test
	void set() {
		SetOperations<String, String> operations = redisTemplate.opsForSet();
		operations.add("students", "Andre");
		operations.add("students", "Andre");
		operations.add("students", "Pernando");
		operations.add("students", "Pernando");
		operations.add("students", "Hutabarat");
		operations.add("students", "Hutabarat");

		assertEquals(3, operations.members("students").size());
		assertThat(operations.members("students"), hasItems("Andre", "Pernando", "Hutabarat"));

		redisTemplate.delete("students");
	}

	@Test
	void zSet() {
		ZSetOperations<String, String> operations = redisTemplate.opsForZSet();
		operations.add("score", "Andre", 100);
		operations.add("score", "Pernando", 80);
		operations.add("score", "Hutabarat", 90);

		assertEquals("Andre", operations.popMax("score").getValue());
		assertEquals("Hutabarat", operations.popMax("score").getValue());
		assertEquals("Pernando", operations.popMax("score").getValue());
	}

	@Test
	void hash() {
		HashOperations<String, Object, Object> operations = redisTemplate.opsForHash();
//		operations.put("user:1", "id", "1");
//		operations.put("user:1", "name", "Andre");
//		operations.put("user:1", "email", "andre@gmail.com");

		Map<Object, Object> map = new HashMap<>();
		map.put("id", "1");
		map.put("name", "Andre");
		map.put("email", "andre@gmail.com");

		operations.putAll("user:1", map);

		assertEquals("1", operations.get("user:1", "id"));
		assertEquals("Andre", operations.get("user:1", "name"));
		assertEquals("andre@gmail.com", operations.get("user:1", "email"));

		redisTemplate.delete("user:1");
	}

	@Test
	void geo() {
		GeoOperations<String, String> operations = redisTemplate.opsForGeo();
		operations.add("sellers", new Point(56.875791, -75.672047), "Toko A");
		operations.add("sellers", new Point(56.875796, -75.672052), "Toko B");

		Distance distance = operations.distance("sellers", "Toko A", "Toko B", Metrics.KILOMETERS);
//		System.out.print(distance);
		assertEquals(0.0006, distance.getValue());

		GeoResults<RedisGeoCommands.GeoLocation<String>> sellers = operations
				.search("sellers", new Circle(
						new Point(56.875794, -75.672050),
						new Distance(5, Metrics.KILOMETERS)
				));

		assertEquals(2, sellers.getContent().size());
		assertEquals("Toko A", sellers.getContent().get(0).getContent().getName());
		assertEquals("Toko B", sellers.getContent().get(1).getContent().getName());

		redisTemplate.delete("sellers");
	}

	@Test
	void hyperLogLog() {
		HyperLogLogOperations<String, String> operations = redisTemplate.opsForHyperLogLog();
		operations.add("traffics", "Andre", "Pernando", "Hutabarat");
		operations.add("traffics", "Ivonia", "Rusdawati", "Hutajuli");
		operations.add("traffics", "Novita", "Sari", "Hutabarat");

		assertEquals(8L, operations.size("traffics"));
	}

	@Test
	void transaction() {
		redisTemplate.execute(new SessionCallback<>() {
			@Override
			public Object execute(RedisOperations operations) throws DataAccessException {
				operations.multi();
				operations.opsForValue().set("test1", "Andre", Duration.ofSeconds(2));
				operations.opsForValue().set("test2", "Hutabarat", Duration.ofSeconds(2));
				operations.exec();
				return null;
			}
		});

		assertEquals("Andre", redisTemplate.opsForValue().get("test1"));
		assertEquals("Hutabarat", redisTemplate.opsForValue().get("test2"));
	}

	@Test
	void pipeline() {
		List<Object> list = redisTemplate.executePipelined(new SessionCallback<>() {
			@Override
			public Object execute(RedisOperations operations) throws DataAccessException {
				operations.opsForValue().set("test1", "Andre", Duration.ofSeconds(2));
				operations.opsForValue().set("test2", "Andre", Duration.ofSeconds(2));
				operations.opsForValue().set("test3", "Andre", Duration.ofSeconds(2));
				operations.opsForValue().set("test4", "Andre", Duration.ofSeconds(2));
				return null;
			}
		});

		assertThat(list, hasSize(4));
		assertThat(list, hasItem(true));
		assertThat(list, not(hasItem(false)));
	}

	@Test
	void publishStream() {
		StreamOperations<String, Object, Object> operations = redisTemplate.opsForStream();
		MapRecord<String, String, String> record = MapRecord.create("stream-1", Map.of(
				"name", "Andre Hutabarat",
				"address", "Indonesia"
		));

		for (int i = 0; i < 10; i++) {
			operations.add(record);
		}
	}

	@Test
	void subscribeStream() {
		StreamOperations<String, Object, Object> operations = redisTemplate.opsForStream();

		try {
			operations.createGroup("stream-1", "sample-group");
		}catch (RedisSystemException exception){
			// group already exists
		}

		List<MapRecord<String, Object, Object>> records = operations.read(Consumer.from("sample-group", "stream-1"),
				StreamOffset.create("stream-1", ReadOffset.lastConsumed()));

		for (MapRecord<String, Object, Object> record : records){
			System.out.println(record);
		}
	}

	@Test
	void pubsub() {
		redisTemplate.getConnectionFactory().getConnection().subscribe(new MessageListener() {
			@Override
			public void onMessage(Message message, byte @Nullable [] pattern) {
				System.out.println("Messagge: " + new String(message.getBody()));
			}
		}, "my-channel".getBytes());


		for (int i = 0; i < 10; i++) {
			redisTemplate.convertAndSend("my-channel", "Hello World: " + i);
		}
	}

	@Test
	void redisList() {
		List<String> list = RedisList.create("names", redisTemplate);
		list.add("Andre");
		list.add("Pernando");
		list.add("Hutabarat");

		List<String> names = redisTemplate.opsForList().range("names", 0, -1);

		assertThat(list, hasItems("Andre", "Pernando", "Hutabarat"));
		assertThat(names, hasItems("Andre", "Pernando", "Hutabarat"));
	}

	@Test
	void redisSet() {
		Set<String> set = RedisSet.create("traffic", redisTemplate);
		set.addAll(Set.of("Andre", "Pernando", "Hutabarat"));
		set.addAll(Set.of("Ivonia", "Pernando", "Hutajulu"));
		assertThat(set, hasItems("Andre", "Pernando", "Hutabarat", "Ivonia", "Hutajulu"));

		Set<String> members = redisTemplate.opsForSet().members("traffic");
		assertThat(members, hasItems("Andre", "Pernando", "Hutabarat", "Ivonia", "Hutajulu"));
	}

	@Test
	void redisZSet() {
		RedisZSet<String> set = RedisZSet.create("winners", redisTemplate);
		set.add("Andre", 100);
		set.add("Pernando", 95);
		set.add("Hutabarat", 90);
		assertThat(set, hasItems("Andre", "Pernando", "Hutabarat"));

		Set<String> members = redisTemplate.opsForZSet().range("winners", 0, -1);
		assertThat(members, hasItems("Andre", "Pernando", "Hutabarat"));

		assertEquals("Andre", set.popLast());
		assertEquals("Pernando", set.popLast());
		assertEquals("Hutabarat", set.popLast());
	}

	@Test
	void redisMap() {
		Map<String, String> map = new DefaultRedisMap<>("user:1", redisTemplate);
		map.put("name", "Andre");
		map.put("address", "Indonesia");
		assertThat(map, hasEntry("name", "Andre"));
		assertThat(map, hasEntry("address", "Indonesia"));

		Map<Object, Object> user = redisTemplate.opsForHash().entries("user:1");
		assertThat(user, hasEntry("name", "Andre"));
		assertThat(user, hasEntry("address", "Indonesia"));
	}

	@Test
	void repository() {
		Product product = Product.builder()
				.id("1")
				.name("Kwetiaw Goreng")
				.price(20_000_000L)
				.build();
		productRepository.save(product);

		Map<Object, Object> map = redisTemplate.opsForHash().entries("products:1");
		assertEquals(product.getId(), map.get("id"));
		assertEquals(product.getName(), map.get("name"));
		assertEquals(product.getPrice().toString(), map.get("price"));

		Product product2 = productRepository.findById("1").get();
		assertEquals(product, product2);
	}

	@Test
	void timeToLive() throws InterruptedException {
		Product product = Product.builder()
				.id("1")
				.name("Kwetiaw Goreng")
				.price(20_000_000L)
				.ttl(3L)
				.build();
		productRepository.save(product);

		assertTrue(productRepository.findById("1").isPresent());
		Thread.sleep(Duration.ofSeconds(5));

		assertFalse(productRepository.findById("1").isPresent());

	}

	@Test
	void cache() {
		Cache cache = cacheManager.getCache("scores");
		cache.put("Andre", 100);
		cache.put("Pernando", 95);

		assertEquals(100, cache.get("Andre", Integer.class));
		assertEquals(95, cache.get("Pernando", Integer.class));

		cache.evict("Andre");
		cache.evict("Pernando");

		assertNull(cache.get("Andre", Integer.class));
		assertNull(cache.get("Pernando", Integer.class));

	}

	@Test
	void findProduct() {
		Product product = productService.getProduct("P-001");
		assertNotNull(product);
		assertEquals("P-001", product.getId());
		assertEquals("sample", product.getName());
		assertEquals(1000L, product.getPrice());

		Product product2 = productService.getProduct("P-001");
		assertEquals(product, product2);
	}

	@Test
	void saveProduct() {
		Product product = Product.builder().id("P-002").name("Sample-2").price(10_000L).build();
		productService.saveProduct(product);

		Product product2 = productService.getProduct("P-002");
		assertEquals(product, product2);
	}

	@Test
	void removeProduct() {
		Product product = productService.getProduct("P-003");
		assertNotNull(product);

		productService.removeProduct("P-003");

		Product product2 = productService.getProduct("P-003");
		assertEquals(product, product2);
	}
}
