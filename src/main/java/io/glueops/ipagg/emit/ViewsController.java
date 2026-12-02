package io.glueops.ipagg.emit;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import io.glueops.ipagg.views.WindowView;

/** Debug view of the rolling window's top IPs as this pod last pushed them: same numbers as the series, without Prometheus. */
@RestController
public class ViewsController {

    private final WindowEmitter emitter;

    public ViewsController(WindowEmitter emitter) {
        this.emitter = emitter;
    }

    @GetMapping("/views/latest")
    public ResponseEntity<WindowView> latest() {
        WindowView view = emitter.latest();
        return view == null ? ResponseEntity.noContent().build() : ResponseEntity.ok(view);
    }
}
