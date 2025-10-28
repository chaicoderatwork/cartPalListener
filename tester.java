package com.bfm.dow.service;

import java.io.File;
import java.io.IOException;
import java.util.HashMap;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

import org.apache.commons.lang3.Validate;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import org.springframework.beans.factory.ObjectFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.PropertySource;
import org.springframework.context.annotation.Lazy;
import org.springframework.stereotype.Service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.node.ArrayNode;

// ---- server/core utilities (adjust these imports to your project’s actual packages)
import com.bfm.dow.server.ProcessExecutor;
import com.bfm.dow.server.ProxyFactory;
import com.bfm.dow.server.RequestContext;
import com.bfm.dow.server.StandardJsonService;
import com.bfm.dow.server.JsonUtils;

// ---- Beam2 client proxies
import com.bfm.dow.service.PrimaryEnvClient;
import com.bfm.dow.service.PreConfigSharedToOthersClient;

@Service
@PropertySource("classpath:config/application-${spring.profiles.active}.properties")
public class PreConfigService {

  // Execution status constants (kept minimal and explicit)
  private static final String STATUS_SUCCESS = "success";
  private static final String STATUS_FAILED  = "failed";

  // Environment tags used for routing
  private static final String ENV_DEV = "DEV";
  private static final String ENV_TST = "TST"; // BLK/Primary

  private static final Logger LOGGER = LogManager.getLogger(PreConfigService.class);

  // ---- Dependencies
  private final JsonUtils jsonUtils;
  private final StandardJsonService standardJsonService;
  private final ObjectFactory<ProcessExecutor> processExecutorFactory;
  private final ObjectFactory<PrimaryEnvClient> primaryEnvClientFactory;
  private final ProxyFactory proxyFactory;
  private final RequestContext requestContext;

  // Log directory (used locally and passed to remote sites)
  private final String cchLogFileDir;

  @Autowired
  public PreConfigService(JsonUtils jsonUtils,
                          StandardJsonService standardJsonService,
                          ObjectFactory<ProcessExecutor> processExecutorFactory,
                          @Lazy @Qualifier("primaryEnvClient") ObjectFactory<PrimaryEnvClient> primaryEnvClientFactory,
                          ProxyFactory proxyFactory,
                          RequestContext requestContext,
                          @Qualifier("cchLogFileDir") String cchLogFileDir) {
    this.jsonUtils = jsonUtils;
    this.standardJsonService = standardJsonService;
    this.processExecutorFactory = processExecutorFactory;
    this.primaryEnvClientFactory = primaryEnvClientFactory;
    this.proxyFactory = proxyFactory;
    this.requestContext = requestContext;
    this.cchLogFileDir = cchLogFileDir;
  }

  /**
   * Orchestrates the pre-config execution:
   * 1) Parse & resolve placeholders (client/orgCode/gpc/ado_pat) once.
   * 2) Execute steps sequentially with a per-step timeout.
   * 3) Route inside this method:
   *      DEV -> local host
   *      TST -> BLK/Primary via Beam2
   *      other -> Shared client via Beam2 (env is the client/site code)
   *
   * Returns: { status, executions[] } where each execution report contains only:
   *          stepNo, status, exitCode, logfile
   */
  public Map<String, Object> executePreConfig(String client,
                                              String orgCode,
                                              String gpcTicket,
                                              String adoPAT,
                                              String configDirectory,
                                              String fileName)
      throws IOException, InterruptedException {

    // Input hardening (short, explicit)
    Validate.notBlank(client,    "client cannot be blank");
    Validate.notBlank(orgCode,   "orgCode cannot be blank");
    Validate.notBlank(gpcTicket, "gpcTicket cannot be blank");
    Validate.notBlank(adoPAT,    "adoPAT cannot be blank");

    LOGGER.info("PreConfig start: client={}, orgCode={}, configDir={}, file={}",
        client, orgCode, configDirectory, fileName);

    // Parse & resolve → ArrayNode of {env, description, command}
    final ArrayNode parsedScripts =
        parseAndResolveScripts(configDirectory, fileName, client, orgCode, gpcTicket, adoPAT);

    // Prepare overall response; keep per-step report minimal by design
    Map<String, Object> overall = new HashMap<>();
    List<Map<String, Object>> executions = new ArrayList<>();
    overall.put("status", STATUS_SUCCESS);
    overall.put("executions", executions);

    // Single-thread pool preserves order + gives us future-based timeout control
    ThreadPoolExecutor executor = new ThreadPoolExecutor(
        1, 1, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>());

    try {
      int stepNo = 0;

      for (JsonNode scriptNode : parsedScripts) {
        stepNo++;

        final String env         = scriptNode.path("env").asText("");          // DEV | TST | <client>
        final String command     = scriptNode.path("command").asText("");      // already resolved
        final String description = scriptNode.path("description").asText("");  // logs only

        LOGGER.info("Step#{} plan: env={}, desc={}", stepNo, env, description);

        Map<String, Object> stepReport;
        try {
          // Route + execute here; no extra router method
          stepReport = executor.submit(() -> {
            if (ENV_TST.equalsIgnoreCase(env)) {
              // BLK/Primary run: send only command + logDir
              return execBLK(stepNo, command);
            } else if (!ENV_DEV.equalsIgnoreCase(env)) {
              // Any non-DEV, non-TST env is treated as "shared client"
              return execShared(stepNo, command, env);
            } else {
              // DEV executes locally
              return execLocal(stepNo, command);
            }
          }).get(30, TimeUnit.MINUTES); // 30-min per-step guard

        } catch (TimeoutException te) {
          LOGGER.error("Step#{} TIMEOUT after 30 minutes", stepNo);
          stepReport = buildStepExecutionReport(stepNo, STATUS_FAILED, -1, null);
          stepReport.put("error", "Step execution timeout (30 min)");
        }

        executions.add(stepReport);

        if (STATUS_FAILED.equals(stepReport.get("status"))) {
          overall.put("status", STATUS_FAILED);
          LOGGER.warn("Step#{} failed → overall marked failed", stepNo);
        }
      }

      LOGGER.info("PreConfig end: status={}", overall.get("status"));
      return overall;

    } catch (ExecutionException ee) {
      overall.put("status", STATUS_FAILED);
      overall.put("error", ee.getCause() == null ? ee.getMessage() : ee.getCause().getMessage());
      LOGGER.error("PreConfig execution error", ee);
      return overall;

    } finally {
      executor.shutdown();
      if (!executor.awaitTermination(30, TimeUnit.MINUTES)) {
        LOGGER.warn("Executor did not terminate in time; forcing shutdownNow()");
        executor.shutdownNow();
      }
    }
  }

  /**
   * Parse and resolve scripts:
   * - Validates presence of scripts[]
   * - Applies placeholder substitution ONCE so executors receive runnable commands
   * Returns ArrayNode of { env, description, command }.
   */
  private ArrayNode parseAndResolveScripts(String configDir,
                                           String fileName,
                                           String client,
                                           String orgCode,
                                           String gpcTicket,
                                           String adoPAT) throws IOException {
    File file = standardJsonService.getValidatedFile(fileName, configDir);
    JsonNode root = jsonUtils.getMapper().readTree(file);
    Validate.isTrue(root.has("scripts") && root.get("scripts").isArray(), "`scripts[]` missing in config");

    var mapper = jsonUtils.getMapper();
    var parsedScripts = mapper.createArrayNode();

    for (JsonNode raw : root.get("scripts")) {
      String env         = raw.path("env").asText("");
      String description = raw.path("description").asText(""); // for logging only
      String command     = raw.path("command").asText("")
          .replace("(client)",   client)
          .replace("(org_code)", orgCode)
          .replace("(gpc)",      gpcTicket)
          .replace("(ado_pat)",  adoPAT);

      var normalized = mapper.createObjectNode();
      normalized.put("env", env);
      normalized.put("description", description);
      normalized.put("command", command);
      parsedScripts.add(normalized);
    }

    LOGGER.info("Parsed {} steps from {}", parsedScripts.size(), file.getAbsolutePath());
    return parsedScripts;
  }

  // -------------------------
  // Execution implementations
  // -------------------------

  /** Execute on local host (DEV). Streams output to a local log file. */
  private Map<String, Object> execLocal(int stepNo, String command) {
    String logFile = String.format("%s/preconfig_%d.log", cchLogFileDir, System.currentTimeMillis());
    try {
      ProcessExecutor pe = processExecutorFactory.getObject();
      LOGGER.info("Step#{} LOCAL: {}", stepNo, command);
      pe.execute(new HashMap<>(), ProcessExecutor.ProcessOutput.FILE, logFile, command);
      pe.waitFor();
      Integer exit = pe.getExitValue();
      int code = (exit == null) ? -1 : exit;
      return buildStepExecutionReport(stepNo, (code == 0 ? STATUS_SUCCESS : STATUS_FAILED), code, logFile);
    } catch (Exception e) {
      LOGGER.error("Step#{} LOCAL exception", stepNo, e);
      Map<String, Object> r = buildStepExecutionReport(stepNo, STATUS_FAILED, -1, logFile);
      r.put("error", e.getMessage());
      return r;
    }
  }

  /** Execute on BLK/Primary (TST) via Beam2. Payload: command + logDir only. */
  private Map<String, Object> execBLK(int stepNo, String command) {
    try {
      ObjectNode req = jsonUtils.getMapper().createObjectNode();
      req.put("command", command);
      req.put("logDir", cchLogFileDir);

      LOGGER.info("Step#{} BLK call: preconfigRunOnBLK", stepNo);
      PrimaryEnvClient primary = primaryEnvClientFactory.getObject();
      JsonNode resp = primary.preconfigRunOnBLK(req);

      JsonNode p = resp.path("payload").isMissingNode() ? resp : resp.path("payload");
      String status = p.path("status").asText(STATUS_FAILED);
      int exit      = p.path("exitCode").asInt(-1);
      String log    = p.path("logfile").asText("");

      return buildStepExecutionReport(stepNo, status, exit, log);

    } catch (Exception e) {
      LOGGER.error("Step#{} BLK exception", stepNo, e);
      Map<String, Object> r = buildStepExecutionReport(stepNo, STATUS_FAILED, -1, null);
      r.put("error", "Primary call failed: " + e.getMessage());
      return r;
    }
  }

  /**
   * Execute on another client site via Beam2 (shared).
   * - `targetClient` is the remote site code (e.g., "NALA", "EMEA").
   * - Uses site-scoped proxy built via ProxyFactory.asOf(userId, targetClient).
   */
  private Map<String, Object> execShared(int stepNo, String command, String targetClient) {
    try {
      final String userId = requestContextUserIdSafe();
      // If your ProxyFactory requires a Class arg, use:
      // PreConfigSharedToOthersClient shared = proxyFactory.asOf(userId, targetClient, PreConfigSharedToOthersClient.class);
      PreConfigSharedToOthersClient shared = proxyFactory.asOf(userId, targetClient);

      ObjectNode req = jsonUtils.getMapper().createObjectNode();
      req.put("command", command);
      req.put("logDir", cchLogFileDir); // remote host writes log locally

      LOGGER.info("Step#{} SHARED:{} call: runStep", stepNo, targetClient);
      JsonNode resp = shared.runStep(userId, req);

      JsonNode p = resp.path("payload").isMissingNode() ? resp : resp.path("payload");
      String status = p.path("status").asText(STATUS_FAILED);
      int exit      = p.path("exitCode").asInt(-1);
      String log    = p.path("logfile").asText("");

      return buildStepExecutionReport(stepNo, status, exit, log);

    } catch (Exception e) {
      LOGGER.error("Step#{} SHARED:{} exception", stepNo, targetClient, e);
      Map<String, Object> r = buildStepExecutionReport(stepNo, STATUS_FAILED, -1, null);
      r.put("error", "Shared call failed: " + e.getMessage());
      return r;
    }
  }

  /**
   * Single-step local execution used by the shared listener.
   * Payload is minimal: {command, logDir}. We honor the global cchLogFileDir.
   */
  public Map<String, Object> executeSingleLocalStep(ObjectNode request) {
    String command = request.path("command").asText("");
    // If you ever want to honor a custom logDir from request, read it here and pass to execLocal.
    return execLocal(-1, command); // stepNo=-1 denotes standalone mode (no orchestration index)
  }

  // ----------------------
  // Small report builder
  // ----------------------
  /**
   * Builds the step execution report with exactly the fields requested:
   * stepNo, status, exitCode, logfile
   */
  private Map<String, Object> buildStepExecutionReport(int stepNo,
                                                       String status,
                                                       int exitCode,
                                                       String logFile) {
    Map<String, Object> m = new HashMap<>();
    m.put("stepNo", stepNo);
    m.put("status", status);
    m.put("exitCode", exitCode);     // -1 when unknown
    if (logFile != null) m.put("logfile", logFile);
    return m;
  }

  /** Best-effort user id for Shared runs; falls back to 'system' outside Beam2 threads. */
  private String requestContextUserIdSafe() {
    try {
      return requestContext.getUserID();
    } catch (Throwable t) {
      LOGGER.debug("No RequestContext user; using 'system'", t);
      return "system";
    }
  }

  // (Other unrelated methods remain unchanged.)
}
