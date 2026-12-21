package io.multipaper.shreddedpaper.loom;

import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class LoomWorldStoreTicketOrderingTest {
    @Test
    void defersPersistentTicketsOnlyForOnlineWorldStore() {
        final ShreddedPaperConfiguration.Loom config = new ShreddedPaperConfiguration().new Loom();
        config.enabled = true;
        config.worldStoreEnabled = true;
        assertTrue(LoomWorldStoreOnline.shouldDeferPersistentTicketActivation(config));
        config.worldStoreEnabled = false;
        assertFalse(LoomWorldStoreOnline.shouldDeferPersistentTicketActivation(config));
        config.worldStoreEnabled = true;
        config.enabled = false;
        assertFalse(LoomWorldStoreOnline.shouldDeferPersistentTicketActivation(config));
        assertFalse(LoomWorldStoreOnline.shouldDeferPersistentTicketActivation((ShreddedPaperConfiguration.Loom) null));
    }

    @Test
    void chunkTicketsStayInTheDimensionSavedDataAllowlist() {
        assertTrue(LoomWorldData.DEFAULT_DIMENSION_SAVED_DATA_ALLOWLIST.contains("minecraft:chunk_tickets"));
    }
}
