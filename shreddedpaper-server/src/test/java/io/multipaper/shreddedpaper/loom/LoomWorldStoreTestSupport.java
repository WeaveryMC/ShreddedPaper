package io.multipaper.shreddedpaper.loom;

import io.multipaper.shreddedpaper.config.ShreddedPaperConfiguration;
import net.minecraft.SharedConstants;
import net.minecraft.server.Bootstrap;

import java.lang.reflect.Field;

final class LoomWorldStoreTestSupport {
    private LoomWorldStoreTestSupport() {
    }

    static void bootstrapMinecraft() {
        try {
            if (ShreddedPaperConfiguration.get() == null) {
                ShreddedPaperConfiguration configuration = new ShreddedPaperConfiguration();
                configuration.loom = configuration.new Loom();
                configuration.multithreading = configuration.new Multithreading();
                configuration.optimizations = configuration.new Optimizations();
                Field instance = ShreddedPaperConfiguration.class.getDeclaredField("instance");
                instance.setAccessible(true);
                instance.set(null, configuration);
            }
            SharedConstants.tryDetectVersion();
            Bootstrap.bootStrap();
        } catch (ReflectiveOperationException exception) {
            throw new ExceptionInInitializerError(exception);
        }
    }
}
