package io.glueops.ipagg.emit;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import io.glueops.ipagg.views.DayView;

/** Debug view of today's top IPs as this pod last pushed them: same numbers as the series, without Prometheus. */
@RestController
public class ViewsController {

    private final DayEmitter emitter;

    public ViewsController(DayEmitter emitter) {
        this.emitter = emitter;
    }

    @GetMapping("/views/latest")
    public ResponseEntity<DayView> latest() {
        DayView view = emitter.latest();
        return view == null ? ResponseEntity.noContent().build() : ResponseEntity.ok(view);
    }
}
