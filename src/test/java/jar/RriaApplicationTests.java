package jar;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class RriaApplicationTests {

	@Test
	void identifiesConnectionStringProperties() {
		assertTrue(RriaApplication.isConnectionStringProperty("spring.datasource.url"));
		assertTrue(RriaApplication.isConnectionStringProperty("service.connection-string"));
		assertFalse(RriaApplication.isConnectionStringProperty("spring.datasource.password"));
	}

	@Test
	void redactsCredentialsFromConnectionStrings() {
		assertEquals("mongodb://****@db.example/app?token=****&tls=true",
				RriaApplication.redactCredentials("mongodb://user:pass@db.example/app?token=secret&tls=true"));
	}

	@Test
	void logsServiceUsernamesButMasksPasswords() {
		assertEquals("app-user", RriaApplication.formatConfigPropertyValue("mongodb_user", "app-user"));
		assertEquals("****", RriaApplication.formatConfigPropertyValue("mongodb_password", "vault-secret"));
		assertEquals("solace-app", RriaApplication.formatConfigPropertyValue("solace_user", "solace-app"));
		assertEquals("****", RriaApplication.formatConfigPropertyValue("solace_password", "solace-secret"));
	}

}
