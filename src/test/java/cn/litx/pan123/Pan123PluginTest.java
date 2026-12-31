package cn.litx.pan123;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.mockito.Mockito.mock;

import org.junit.jupiter.api.Test;
import run.halo.app.plugin.PluginContext;

class Pan123PluginTest {

    @Test
    void startAndStopAreNoOps() {
        var plugin = new Pan123Plugin(mock(PluginContext.class));
        assertDoesNotThrow(plugin::start);
        assertDoesNotThrow(plugin::stop);
    }
}
