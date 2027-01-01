package com.bank.fraud.producer;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
@RequestMapping("/api/replay")
public class ReplayController {

    private final CsvReplayService replayService;

    public ReplayController(CsvReplayService replayService) {
        this.replayService = replayService;
    }

    @PostMapping("/start")
    public ResponseEntity <Map<String, Object>> start(
            @RequestParam(name="delayMs",required = false) Long delayMs,
            @RequestParam(name="limit",required = false) Integer limit) {

        boolean started = replayService.startReplay(delayMs, limit);
        if (!started) {
            return ResponseEntity.badRequest().body(Map.of(
                    "status", "ALREADY_RUNNING",
                    "sentCount", replayService.getSentCount()
            ));
        }

        return ResponseEntity.ok(Map.of(
                "status", "STARTED",
                "message", "Sparkov transaction stream has started publishing to Kafka."
        ));
    }

    @PostMapping("/stop")
    public ResponseEntity <Map<String, Object>> stop() {
        boolean stopped = replayService.stopReplay();
        return ResponseEntity.ok(Map.of(
                "status", stopped ? "STOPPED" : "NOT_RUNNING",
                "sentCount", replayService.getSentCount()
        ));
    }

    @GetMapping("/status")
    public ResponseEntity <Map<String, Object>> status() {
        return ResponseEntity.ok(Map.of(
                "running", replayService.isRunning(),
                "sentCount", replayService.getSentCount()
        ));
    }
}