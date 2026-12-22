package cn.litx.pan123;

import org.springframework.stereotype.Component;
import run.halo.app.plugin.BasePlugin;
import run.halo.app.plugin.PluginContext;

/**
 * 123 云盘存储策略插件入口。
 */
@Component
public class Pan123Plugin extends BasePlugin {

    public Pan123Plugin(PluginContext pluginContext) {
        super(pluginContext);
    }

    @Override
    public void start() {
        // Nothing to do on start.
    }

    @Override
    public void stop() {
        // Nothing to do on stop.
    }
}