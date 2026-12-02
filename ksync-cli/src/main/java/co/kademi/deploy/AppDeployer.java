/*
 *       Copyright Kademi
 */
package co.kademi.deploy;

import co.kademi.sync.KSync3;
import co.kademi.sync.commands.PublishCommand;
import co.kademi.sync.KSync3Utils;
import co.kademi.sync.KSyncUtils;
import co.kademi.sync.SetupException;
import static co.kademi.sync.KSyncUtils.writeLoginProps;
import io.milton.common.Path;
import io.milton.event.EventManagerImpl;
import io.milton.http.exceptions.BadRequestException;
import io.milton.http.exceptions.ConflictException;
import io.milton.http.exceptions.NotAuthorizedException;
import io.milton.http.exceptions.NotFoundException;
import io.milton.httpclient.Host;
import co.kademi.sync.BearerHost;
import co.kademi.sync.oauth.OAuth2Client;
import io.milton.httpclient.HttpException;
import io.milton.httpclient.HttpResult;
import io.milton.httpclient.PropFindResponse;
import io.milton.httpclient.RespUtils;
import io.milton.sync.HttpBlobStore;
import io.milton.sync.HttpBloomFilterHashCache;
import io.milton.sync.HttpHashStore;
import io.milton.sync.MinimalPutsBlobStore;
import io.milton.sync.MinimalPutsHashStore;
import io.milton.sync.triplets.BerkeleyDbFileHashCache;
import io.milton.sync.triplets.BlockingBlobStore;
import io.milton.sync.triplets.BlockingHashStore;
import io.milton.sync.triplets.FileSystemWatchingService;
import io.milton.sync.triplets.MemoryLocalTripletStore;
import io.milton.sync.triplets.SyncHashCache;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.net.ConnectException;
import java.net.MalformedURLException;
import java.net.SocketTimeoutException;
import java.net.URL;
import java.net.UnknownHostException;
import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import net.sf.json.JSONArray;
import net.sf.json.JSONObject;
import org.apache.commons.collections.ComparatorUtils;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.StringUtils;
import org.hashsplit4j.api.BlobImpl;
import org.hashsplit4j.api.BlobStore;
import org.hashsplit4j.api.Fanout;
import org.hashsplit4j.api.HashStore;
import org.hashsplit4j.store.FileSystem2BlobStore;
import org.hashsplit4j.store.FileSystem2HashStore;
import org.slf4j.LoggerFactory;

/**
 *
 * @author brad
 */
public class AppDeployer {

    private static final org.slf4j.Logger log = LoggerFactory.getLogger(AppDeployer.class);

    public static final String DEFAULT_VERSION = "1.0.0";

    public static AppProperties getAppProperties(File appDir) {
        try {
            File versionFile = new File(appDir, "app-version.txt");
            File propertiesFile = new File(appDir, "app.properties");

            // Check for app-version.txt
            if (versionFile.exists()) {
                String version = FileUtils.readFileToString(versionFile, Charset.defaultCharset());
                if (StringUtils.isNotBlank(version)) {
                    version = StringUtils.trim(version);

                    return new AppProperties(version, null);
                }
            } // Check for app.properties
            else if (propertiesFile.exists()) {
                Properties prop = new Properties();
                try (FileInputStream fis = new FileInputStream(propertiesFile)) {
                    prop.load(fis);

                    String version = (String) prop.getOrDefault("version", DEFAULT_VERSION);
                    String clusters = (String) prop.getOrDefault("clusters", null);

                    return new AppProperties(version, clusters);
                }
            }
        } catch (IOException e) {
            log.error("Error reading version or properties file: {}", e.getMessage(), e);
        }

        // Default
        return new AppProperties(DEFAULT_VERSION, null);
    }

    public static void publish(PublishCommand cmd) throws Exception {
        log.info("Publishing..");

        KSyncUtils.withDir((File dir) -> {
            PublishManifest manifest = PublishManifest.load(dir);
            PublishManifest.Target target = null;
            if (cmd.target != null) {
                if (manifest == null) {
                    throw new SetupException("--target " + cmd.target + " needs a " + PublishManifest.FILE + " with a [targets." + cmd.target + "] table in " + dir.getAbsolutePath());
                }
                target = manifest.target(cmd.target);
            }
            File configDir = new File(dir, ".ksync");
            configDir.mkdirs();

            String url = cmd.connection.url;
            log.debug(url);
            KSyncUtils.migrateLegacyCredentials(url, configDir);

            String authToken = cmd.connection.authToken();
            if (StringUtils.isNotBlank(authToken) && authToken.contains(",")) {
                String[] arr = authToken.split(",");
                String userName = arr[0].trim();
                String token = arr[1].trim();
                String userUrl = "/users/" + userName;
                writeLoginProps(userUrl, token, url);
            }

            Map cookies = KSyncUtils.getCookies(url);
            OAuth2Client oauth = KSyncUtils.oauth2SessionOrNull(url, cmd.connection.apiKey());
            // see KSyncUtils.withKsync: --user is in an exclusive group, so no default reaches it
            Properties props = KSyncUtils.readProps(configDir);
            String givenUser = StringUtils.defaultIfBlank(cmd.connection.user(), props.getProperty("user"));
            String user = KSync3Utils.resolve(givenUser, "user", KSyncUtils.USER_PROMPT, oauth == null && cookies.isEmpty());
            String password = null;
            if (oauth == null && cookies.isEmpty()) {
                password = KSync3Utils.getPassword(cmd.connection.password(), user, url);
            }

            co.kademi.sync.Ignores ignores = co.kademi.sync.Ignores.load(dir, KSync3Utils.split(cmd.connection.ignore));

            AppDeployer d;
            try {
                d = new AppDeployer(dir, url, user, password, cmd.appIds, cookies, oauth);
                d.force = cmd.force;
                d.report = cmd.report;
                d.retries = cmd.retries;
                d.manifest = manifest;
                if (manifest != null) {
                    manifest.warnings.forEach(log::warn);
                    d.results.warnings.addAll(manifest.warnings);
                }
                d.target = target;
                d.ignores = ignores;

                log.debug("---- OPTIONS ----");
                log.debug("url: " + url);
                log.debug("dir: " + dir.getAbsolutePath());
                log.debug("  -report: " + d.report);
                log.debug("  -force: " + d.force);
                log.debug("  -appIds: " + cmd.appIds);
                log.debug("  -ignore: " + ignores);
                log.debug("--------------");
                d.upsync();

                if (!d.results.errors.isEmpty()) {
                    System.exit(1);
                }
            } catch (RuntimeException ex) {
                throw ex;
            } catch (Exception ex) {
                throw new RuntimeException(ex);
            }

            log.debug("Completed");
        }, cmd);
    }

    private final File rootDir;
    private final Host client;
    private final List<String> appIds;
    private final Results results = new Results();

    private HttpBlobStore httpBlobStore;
    private HttpHashStore httpHashStore;

    private final BlobStore localBlobStore;
    private final HashStore localHashStore;

    private boolean report; // if true, dont make any changes
    private boolean force;
    private int retries;
    private PublishManifest manifest;
    private PublishManifest.Target target; // null without --target
    private final Set<String> targetMatched = new HashSet<>();
    private Throwable syncFailure;
    private int missingRounds;
    private final Set<String> needsMarketItem = new HashSet<>();
    private final Set<String> versionsCreated = new HashSet<>();
    private co.kademi.sync.Ignores ignores = co.kademi.sync.Ignores.none();
    private final ScheduledExecutorService scheduledExecutorService;
    private final FileSystemWatchingService fileSystemWatchingService;
    private final SyncHashCache fileHashCache;

    public AppDeployer(File dir, String sRemoteAddress, String user, String password, List<String> appIds, Map<String, String> cookies) throws MalformedURLException {
        this(dir, sRemoteAddress, user, password, appIds, cookies, null);
    }

    public AppDeployer(File dir, String sRemoteAddress, String user, String password, List<String> appIds, Map<String, String> cookies, OAuth2Client oauth) throws MalformedURLException {
        this.rootDir = dir;

        URL url = new URL(sRemoteAddress);
        int timeout = 180000;
        //client = new Host(url.getHost(), url.getPort(), user, password, null);
        if (oauth != null) {
            // Bearer auth carries the identity, so no cookies and no Basic auth
            client = new BearerHost(url.getHost(), "/", url.getPort(), user, oauth::accessToken, timeout);
        } else {
            client = new Host(url.getHost(), "/", url.getPort(), user, password, null, timeout, new java.util.concurrent.ConcurrentHashMap<>(), null);
            // getCookies gives an empty map, not null, when there is no saved login, and -u needs Basic auth sent up front
            if (cookies != null && !cookies.isEmpty()) {
                client.getCookies().putAll(cookies);
                client.setUsePreemptiveAuth(false);
            }
        }
        client.setUseDigestForPreemptiveAuth(false);
        boolean secure = url.getProtocol().equals("https");
        client.setSecure(secure);
        // Ids are compared with equals, so stray space around one would quietly skip that app
        this.appIds = appIds == null ? null : appIds.stream().map(String::trim).collect(Collectors.toList());

        File tmpDir = new File(System.getProperty("java.io.tmpdir"));
        File localDataDir = new File(tmpDir, "appDeployer");
        String dataDirName = "appDeployer-filecache-" + client.server;
        if (StringUtils.isNotBlank(user)) {
            dataDirName += "-" + user;
        }
        File envDir = new File(tmpDir, dataDirName);
        log.debug("Using local data dir {}", localDataDir);

        localBlobStore = new FileSystem2BlobStore(new File(localDataDir, "blobs"));
        localHashStore = new FileSystem2HashStore(new File(localDataDir, "hash"));

        scheduledExecutorService = Executors.newScheduledThreadPool(1);
        // Publish scans once and never watches; this only lends the scans an executor
        fileSystemWatchingService = new FileSystemWatchingService(null, scheduledExecutorService);
        fileHashCache = new BerkeleyDbFileHashCache(envDir);
    }

    public void upsync() throws IOException {

        try {
            this.client.doOptions(Path.root);
        } catch (NotAuthorizedException nae) {
            log.error("Not authorised to access server. Please check your user name and password");
            results.errors.add("Not authorised to access " + client.server);
            return;
        } catch (Exception ex) {
            log.error("Exeption connecting to server. Please check connection details", ex);
            results.errors.add("Could not connect to " + client.server + ": " + ex.getMessage());
            return;
        }

        if (manifest == null) {
            upSyncMarketplaceDir(new File(rootDir, "themes"), true, false, false, Collections.emptyList());
            upSyncMarketplaceDir(new File(rootDir, "apps"), false, true, false, Collections.emptyList());
            upSyncMarketplaceDir(new File(rootDir, "libs"), false, false, false, Collections.emptyList());
            upSyncMarketplaceDir(new File(rootDir, "recipes"), false, false, true, Collections.emptyList());
        } else {
            for (PublishManifest.Tier tier : manifest.tiers) {
                upSyncMarketplaceDir(new File(rootDir, tier.dir), tier.type.equals("theme"), tier.type.equals("app"), tier.type.equals("recipe"), tier.first);
            }
        }
        if (target != null) {
            // A misspelt name would otherwise put that app on, or leave it off, the target without a word
            List<String> unmatched = new ArrayList<>(target.include);
            unmatched.addAll(target.exclude);
            unmatched.removeAll(targetMatched);
            if (!unmatched.isEmpty()) {
                results.warnings.add(PublishManifest.FILE + " target names " + unmatched + ", but there is no such folder in any tier");
            }
        }

        System.out.println("");
        System.out.println("");
        System.out.println("");
        System.out.println("-------- RESULTS -------------");
        System.out.println("-- INFO -- ");
        for (String s : results.infos) {
            System.out.println(s);
        }
        System.out.println("-- WARNINGS -- ");
        for (String s : results.warnings) {
            System.out.println(s);
        }
        System.out.println("-- ERRORS -- ");
        for (String s : results.errors) {
            System.out.println(s);
        }
        System.out.println("");
        System.out.println("");
        System.out.println("");
    }

    private void upSyncMarketplaceDir(File dir, boolean isTheme, boolean isApp, boolean isRecipe, List<String> first) throws IOException {
        log.debug("upsync {} {} {}", dir, isTheme, isApp);
        File[] children = dir.listFiles(File::isDirectory);
        if (children == null) {
            log.warn("No child dirs in " + dir.getAbsolutePath());
            if (manifest != null) {
                results.warnings.add(PublishManifest.FILE + " lists " + dir.getName() + ", but there is no such folder");
            }
            return;
        }
        List<String> names = new ArrayList<>();
        for (File child : children) {
            names.add(child.getName());
        }
        Collections.sort(names);
        List<String> missing = new ArrayList<>();
        List<String> ordered = PublishManifest.order(first, names, missing);
        if (!missing.isEmpty()) {
            String warning = PublishManifest.FILE + " puts " + missing + " first in " + dir.getName() + ", but there is no such folder";
            log.warn(warning);
            results.warnings.add(warning);
        }
        for (String appName : ordered) {
            File appDir = new File(dir, appName);
            if (isProcess(appDir)) {
                publishWithRetries(appName, isTheme, isApp, isRecipe, appDir);
            }
        }
    }

    /** A publish that fails often works on the next try, so an app only counts as failed once its retries are used up. */
    private void publishWithRetries(String appName, boolean isTheme, boolean isApp, boolean isRecipe, File appDir) {
        boolean givenForce = force;
        int tries = report ? 0 : retries;
        try {
            for (int attempt = 0;; attempt++) {
                int before = results.errors.size();
                syncFailure = null;
                try {
                    processAppDir(appName, isTheme, isApp, isRecipe, appDir, fileSystemWatchingService);
                } catch (RuntimeException ex) {
                    log.error("Publishing " + appName + " failed", ex);
                    syncFailure = ex;
                    results.errors.add(appName + " - " + KSync3.rootCauseMessage(ex));
                }
                if (results.errors.size() == before) {
                    return;
                }
                if (isLoginProblem(syncFailure)) {
                    throw new co.kademi.sync.SetupException("Publishing " + appName + " was refused: " + KSync3.rootCauseMessage(syncFailure)
                            + ". Check the login for " + client.server + ", eg run: ksync3 login");
                }
                if (attempt >= tries) {
                    return;
                }
                List<String> failed = results.errors.subList(before, results.errors.size());
                for (String e : failed) {
                    results.warnings.add("Try " + (attempt + 1) + " failed, tried again: " + e);
                }
                failed.clear();
                log.warn("Publishing {} failed, trying again ({} of {})", appName, attempt + 2, tries + 1);
                pause(5000L * (attempt + 1));
                // Only a version this run created is overwritten; a failure before the published check must not force one
                force = givenForce || versionsCreated.contains(appName);
            }
        } finally {
            force = givenForce;
        }
    }

    private static boolean isLoginProblem(Throwable ex) {
        for (Throwable t = ex; t != null; t = t.getCause()) {
            if (t instanceof NotAuthorizedException || t instanceof co.kademi.sync.oauth.NotLoggedInException) {
                return true;
            }
        }
        return false;
    }

    private void processAppDir(String appName, boolean isTheme, boolean isApp, boolean isRecipe, File appDir, FileSystemWatchingService fileWatchService) throws RuntimeException {
        log.debug("checkCreateApp {} {}", appName);
        String appPath = "/manageApps/" + appName;
        if (!doesExist(appPath)) {
            if (createApp(appName, isTheme, isApp, isRecipe)) {
                needsMarketItem.add(appName);
                log.debug("created app {}", appName);
            } else {
                results.errors.add(appName + " - couldnt create app");
                return;
            }
        }

        AppProperties appProperties = getAppProperties(appDir);
        String versionName = appProperties.getVersion();

        String appVersionPath = "/repositories/" + appName + "/" + versionName + "/";
        boolean doesVersionExist = doesExist(appVersionPath);

        if (doesVersionExist) {
            if (force) {
                log.info("App version is already published " + appVersionPath + " but force is on so will continue..");
            } else {
                log.info("App version is already published " + appVersionPath + ", so ignoring");
                return;
            }

            // Check that local and remote hashes match, and warn if they dont
            String localHash = getLocalHash(appName, versionName, appDir);
            if (localHash == null) {
                log.warn("Could not get local hash for " + appDir);
                if (!force) {
                    results.errors.add(appName + " version " + versionName + " is already published, but could not find local hash to compare");
                    return;
                }
            } else {
                String branchPath = "/repositories/" + appName + "/" + versionName + "/";
                String remoteHash = getRemoteHash(branchPath);
                if (localHash.equals(remoteHash)) {
                    if (!force) {
                        log.debug("App is an exact match local and remote ={}", localHash);
                        results.infos.add(appName + " version " + versionName + " is already published, and exactly matches local " + localHash);
                        return;
                    } else {
                        log.warn("App is the same as published version, but force is true so will republish. app={} version={} local={} remote={}", appName, versionName, localHash, remoteHash);
                    }
                } else {
                    log.warn("App is not the same as published version so will republish. app={} version={} local={} remote={}", appName, versionName, localHash, remoteHash);
                }
            }
        }

        syncFailure = null;
        int errorsBefore = results.errors.size();
        String localHash = upSyncMarketplaceVersionDir(appName, versionName, appDir, fileWatchService);
        if (localHash != null) {

            if (needsMarketItem.contains(appName)) {
                if (!addToMarketPlace(appName)) {
                    return;
                }
                needsMarketItem.remove(appName);
            }

            String branchPath = "/repositories/" + appName + "/";

            if (report) {
                results.infos.add(appName + " - Would have published version " + branchPath + "/" + versionName + " with local hash " + localHash);
            } else {
                if (makeCurrentVersionLive(branchPath, versionName)) {
                    // Republic, so the live version is the published version
                    if (!publishApp(appName, appProperties.getClusters())) {
                        results.errors.add(appName + " - Pushed, but could not (re)publish app to marketplace " + appPath);
                        return;
                    }

                    results.infos.add(appName + " - Published " + appName + " version " + versionName + " with hash " + localHash);
                } else {
                    results.errors.add(appName + " - Failed to publish version " + appName);
                }
            }

        } else {
            if (results.errors.size() == errorsBefore) {
                results.errors.add(appName + " Failed to sync local to remote " + appName + (syncFailure == null ? "" : ": " + KSync3.rootCauseMessage(syncFailure)));
            }
        }

    }

    private String upSyncMarketplaceVersionDir(String appName, String versionName, File localRootDir, FileSystemWatchingService fileWatchService) {
        log.debug("upSyncMarketplaceVersionDir app={}", appName);
        try {
            if (!checkCreateAppVersion(appName, versionName)) {
                return null;
            }

            String branchPath = "/repositories/" + appName + "/" + versionName + "/";

            HttpBloomFilterHashCache blobsHashCache = null;
            HttpBloomFilterHashCache chunckFanoutHashCache = null;
            HttpBloomFilterHashCache fileFanoutHashCache = null;
            if (!report) {
                blobsHashCache = new HttpBloomFilterHashCache(client, branchPath, "type", "blobs-bloom");
                chunckFanoutHashCache = new HttpBloomFilterHashCache(client, branchPath, "type", "chunks-bloom");
                fileFanoutHashCache = new HttpBloomFilterHashCache(client, branchPath, "type", "files-bloom");
            }

            httpBlobStore = new HttpBlobStore(client, blobsHashCache);
            httpBlobStore.setBaseUrl("/_hashes/blobs/");

            httpHashStore = new HttpHashStore(client, chunckFanoutHashCache, fileFanoutHashCache);
            httpHashStore.setChunksBaseUrl("/_hashes/chunkFanouts/");
            httpHashStore.setFilesBasePath("/_hashes/fileFanouts/");

            MinimalPutsBlobStore mpBlobStore = new MinimalPutsBlobStore(httpBlobStore);
            MinimalPutsHashStore mpHashStore = new MinimalPutsHashStore(httpHashStore);

            BlobStore blobStore;
            HashStore hashStore;
            if (report) {
                blobStore = localBlobStore;
                hashStore = localHashStore;
            } else {
                blobStore = new AppDeployerBlobStore(client, localBlobStore, mpBlobStore, true);
                hashStore = new AppDeployerHashStore(client, localHashStore, mpHashStore);
            }

            AtomicBoolean needsPush = new AtomicBoolean();
            MemoryLocalTripletStore s = new MemoryLocalTripletStore(localRootDir, new EventManagerImpl(), blobStore, hashStore, (String rootHash) -> {
                needsPush.set(true);
            }, null, fileWatchService, ignoresFor(localRootDir), fileHashCache);

            String newHash = s.scan();

            if (blobStore instanceof BlockingBlobStore) {
                BlockingBlobStore bbs = (BlockingBlobStore) blobStore;
                bbs.checkComplete();
            }
            if (hashStore instanceof BlockingHashStore) {
                BlockingHashStore bhs = (BlockingHashStore) hashStore;
                bhs.checkComplete();
            }

            log.debug("HttpBlobStore: gets={} sets={}", httpBlobStore.getGets(), httpBlobStore.getSets());
            log.debug("HttpHashStore: gets={} sets={}", httpHashStore.getGets(), httpHashStore.getSets());

            if (needsPush.get() || force) {
                try {
                    if (needsPush.get()) {
                        log.debug("File changed in {}, new repo hash {}", localRootDir, newHash);
                    } else {
                        log.debug("No file changes detected, but force is on so will push, repo hash {}", localRootDir, newHash);
                    }
                    int errorsBefore = results.errors.size();
                    missingRounds = 0;
                    push(appName, newHash, branchPath);
                    if (results.errors.size() > errorsBefore) {
                        return null;
                    }

                } catch (Exception ex) {
                    log.error("Exception in file changed event handler", ex);
                    syncFailure = ex;
                    return null;
                }
            }

            return newHash;
        } catch (Exception ex) {
            log.error("Exception upsyncing " + appName, ex);
            syncFailure = ex;
            return null;
        }
    }

    private void push(String appName, String localRootHash, String branchPath) {
        String remoteHash = getRemoteHash(branchPath);
        if (remoteHash == null) {
            results.errors.add(appName + " - could not read the hash of " + branchPath);
            return;
        }
        if (remoteHash.equals(localRootHash)) {
            if (!force) {
                log.info("No change. Local repo is exactly the same as remote hash={}", localRootHash);
                return;
            }
        }
        if (report) {
            log.debug("Not doing push {} because in report mode", branchPath);
            return;
        }

        // Now set the hash on the repo, and check for any missing objects
        Map<String, String> params = new HashMap<>();
        params.put("newHash", localRootHash);
        params.put("validate", "async");
        try {
            log.debug("PUSH Local: {} Remote: {}", localRootHash, remoteHash);
            String res = client.post(branchPath, params);

            // Get the JobID to poll with
            JSONObject jsonRes = JSONObject.fromObject(res);
            Object statusOb = jsonRes.get("status");
            if (statusOb != null) {
                Boolean st = (Boolean) statusOb;
                if (st) {
                    log.debug("Push async started ok");
                    JSONObject data = (JSONObject) jsonRes.get("data");
                    Long jobId = asLong(data.get("jobId"));

                    pollForPushComplete(jobId, appName, localRootHash, branchPath);
                } else {
                    results.errors.add(appName + " - EXCEPTION: Failed to push to " + branchPath + ", got negative status from async push request");
                }
            } else {
                results.errors.add(appName + " - EXCEPTION: Failed to push to " + branchPath + ", got no status from async push request");
            }

        } catch (HttpException | NotAuthorizedException | ConflictException | BadRequestException | NotFoundException ex) {
            results.errors.add(appName + " - EXCEPTION: Failed to push to " + branchPath + " because " + ex.getMessage());
            throw new RuntimeException(ex);
        }
    }

    private String getRemoteHash(String path) {
        try {
            byte[] resp = client.get(path + "/?type=hash");
            String s = new String(resp);
            return s;
        } catch (HttpException | NotAuthorizedException | BadRequestException | ConflictException | NotFoundException ex) {
            throw new RuntimeException(ex);
        }
    }

    private boolean checkCreateAppVersion(String appName, String versionName) throws NotAuthorizedException, UnknownHostException, SocketTimeoutException, IOException, ConnectException, HttpException {
        // Now check for the version
        String appBasPath = "/repositories/" + appName + "/";
        String versionPath = appBasPath + versionName;
        if (!doesExist(versionPath)) {
            log.debug("Version does not exist app={} version={}", appName, versionName);
            if (createVersion(appBasPath, versionName)) {
                log.debug("Created version {}", versionName);
                versionsCreated.add(appName);
            } else {
                if (report) {
                    results.infos.add(appName + " - Would have created " + versionName + " because that version doesnt exist");
                    return false;
                } else {
                    throw new RuntimeException("Couldnt create version " + versionPath);
                }
            }
        } else {
            log.debug("Version already exists app={} version={}", appName, versionName);
        }
        return true;
    }

    private boolean doesExist(String path) {
        try {
            try {
                client.options(path);
                // exists, all good
                return true;
            } catch (NotFoundException ex) {
                return false;
            }
        } catch (NotAuthorizedException | IOException | HttpException ex) {
            throw new RuntimeException(ex);
        }

    }

    private boolean createApp(String appName, boolean isTheme, boolean isApp, boolean isRecipe) {
        if (report) {
            log.debug("Not doing create app {} because in report mode", appName);
            return false;
        }
        Map<String, String> params = new HashMap<>();
        params.put("newAppName", appName);
        params.put("newTitle", appName);
        params.put("providesTheme", isTheme + "");
        params.put("providesApp", isApp + "");
        params.put("providesRecipe", isRecipe + "");

        try {
            log.debug("createApp {}", appName);
            String res = client.post("/manageApps/", params);
            JSONObject jsonRes = JSONObject.fromObject(res);
            Object statusOb = jsonRes.get("status");
            if (statusOb != null) {
                Boolean st = (Boolean) statusOb;
                if (st) {
                    log.debug("Created ok");
                    return true;
                }
            }
            log.debug("Create app failed", res);
            return false;

        } catch (HttpException | NotAuthorizedException | ConflictException | BadRequestException | NotFoundException ex) {
            throw new RuntimeException("Exception creating app " + appName, ex);
        }
    }

    private boolean createVersion(String appBasPath, String versionName) {
        if (report) {
            log.debug("Not doing create version {}/{} because in report mode", appBasPath, versionName);
            return false;
        }
        try {
            Path p = Path.path(appBasPath);
            String appPath = p + "/";
            List<PropFindResponse> list = client.propFind(appPath, 1, RespUtils.davName("name"), RespUtils.davName("resourcetype"), RespUtils.davName("iscollection"));
            List<String> versions = new ArrayList<>();
            log.debug("createVersion: looking for highest version, found {} child resources", list.size());
            for (PropFindResponse l : list) {
                if (l.isCollection()) {
                    String name = l.getName();
                    if (!name.equals("live-videos") && !name.startsWith("version")) {
                        versions.add(name);
                    }
                }
            }
            String highestVersion;
            if (versions.isEmpty()) {
                log.debug("createVersion: no existing versions, use default 'version1', tried propfind path {}", appPath);
                highestVersion = "version1";
            } else {
                versions.sort(ComparatorUtils.NATURAL_COMPARATOR);
                highestVersion = versions.get(versions.size() - 1);
            }
            log.debug("Found highest version {} of app {}", highestVersion, appBasPath);

            String version1 = appBasPath + highestVersion;
            Map<String, String> params = new HashMap<>();
            params.put("copyToName", versionName);

            log.debug("createVersion {} -> {}", version1, versionName);
            String res = client.post(version1, params);
            JSONObject jsonRes = JSONObject.fromObject(res);
            Object statusOb = jsonRes.get("status");
            if (statusOb != null) {
                Boolean st = (Boolean) statusOb;
                if (st) {
                    log.debug("Created ok");
                    return true;
                }
            }
            log.debug("Create version failed", res);
            return false;

        } catch (HttpException | NotAuthorizedException | ConflictException | BadRequestException | NotFoundException | IOException ex) {
            throw new RuntimeException("Exception creating app " + versionName, ex);
        }

    }

    private boolean addToMarketPlace(String appName) {
        log.debug("addToMarketPlace: {}", appName);
        if (report) {
            log.debug("Not doing addToMarketPlace {} because in report mode", appName);
            return false;
        }
        // http://localhost:8080/manageApps/test1/
        String pubPath = "/manageApps/" + appName + "/";
        Map<String, String> params = new HashMap<>();
        params.put("createMarketItem", "true");
        params.put("uniqueName", appName);
        try {
            String res = client.post(pubPath, params);
            JSONObject jsonRes = JSONObject.fromObject(res);
            Object statusOb = jsonRes.get("status");
            if (statusOb != null) {
                Boolean st = (Boolean) statusOb;
                if (st) {
                    log.info("Published ok");
                    return true;
                }
            }
            JSONArray messages = jsonRes.optJSONArray("messages");
            results.errors.add(appName + " - not added to the marketplace: " + (messages == null || messages.isEmpty() ? res : StringUtils.join(messages, ". ")));
            return false;

        } catch (HttpException | NotAuthorizedException | ConflictException | BadRequestException | NotFoundException ex) {
            throw new RuntimeException("Exception adding app to marketplace" + appName, ex);
        }
    }

    private boolean publishApp(String appName, String clusters) {
        log.info("publishApp: {}", appName);
        if (report) {
            log.info("Not doing publishApp {} because in report mode. Clusters {}", appName, clusters);
            return false;
        }

        // http://localhost:8080/manageApps/test1/
        String pubPath = "/manageApps/" + appName + "/";
        Map<String, String> params = new HashMap<>();
        params.put("publishApp", "true");
        params.put("clusters", clusters);

        try {
            String res = client.post(pubPath, params);
            JSONObject jsonRes = JSONObject.fromObject(res);
            Object statusOb = jsonRes.get("status");
            if (statusOb != null) {
                Boolean st = (Boolean) statusOb;
                if (st) {
                    log.info("Published ok");
                    return true;
                }
            }

            log.debug("add to market place failed - {}", res);
            return false;
        } catch (HttpException | NotAuthorizedException | ConflictException | BadRequestException | NotFoundException ex) {
            throw new RuntimeException("Exception publishing app to marketplace" + appName, ex);
        }
    }

    /**
     * Make this the live branch
     *
     * @param appBasPath
     * @param versionName
     * @return
     */
    private boolean makeCurrentVersionLive(String appBasPath, String versionName) {
        log.info("publishVersion: app path={} version={}", appBasPath, versionName);
        if (report) {
            log.info("Not doing publishVersion {}/{} because in report mode", appBasPath, versionName);
            return false;
        }
        // http://localhost:8080/repositories/test1/1.0.0/publish
        String pubPath = appBasPath + "/" + versionName + "/publish";
        Map<String, String> params = new HashMap<>();
        try {
            log.info("publishVersion {} -> {}", appBasPath, versionName);
            String res = client.post(pubPath, params);
            JSONObject jsonRes = JSONObject.fromObject(res);
            Object statusOb = jsonRes.get("status");
            if (statusOb != null) {
                Boolean st = (Boolean) statusOb;
                if (st) {
                    log.info("Published ok");
                    return true;
                }
            }
            log.debug("Create version failed", res);
            return false;

        } catch (HttpException | NotAuthorizedException | ConflictException | BadRequestException | NotFoundException ex) {
            throw new RuntimeException("Exception publishing app " + versionName, ex);
        }
    }

    /**
     * The ignore rules as seen from one app's version directory. They are loaded once, at the
     * folder the publish was run from, but each version directory is scanned as its own root, so
     * the paths offered to them are relative to that and need rebasing to line up.
     */
    private co.kademi.sync.Ignores ignoresFor(File localRootDir) {
        java.nio.file.Path base = rootDir.getAbsoluteFile().toPath().normalize();
        java.nio.file.Path dir = localRootDir.getAbsoluteFile().toPath().normalize();
        if (!dir.startsWith(base)) {
            log.warn("Publishing {} from outside {}, so its ignore rules are not applied", dir, base);
            return ignores;
        }
        return ignores.under(base.relativize(dir).toString().replace(File.separatorChar, '/'));
    }

    private boolean isProcess(File appDir) {
        boolean inTarget = true;
        if (target != null) {
            List<String> included = matching(target.include, appDir);
            List<String> excluded = matching(target.exclude, appDir);
            targetMatched.addAll(included);
            targetMatched.addAll(excluded);
            inTarget = !included.isEmpty() && excluded.isEmpty();
        }
        return inTarget && (appIds == null || appIds.isEmpty() || !matching(appIds, appDir).isEmpty());
    }

    /** @return those of ids that name appDir: * for everything, /dir for every folder in dir, or the folder's own name */
    static List<String> matching(List<String> ids, File appDir) {
        List<String> named = new ArrayList<>();
        for (String s : ids) {
            if (s.equals("*") || s.equals(appDir.getName()) || (s.startsWith("/") && appDir.getParentFile().getName().equals(s.substring(1)))) {
                named.add(s);
            }
        }
        return named;
    }

    private String getLocalHash(String appName, String versionName, File localRootDir) {
        log.debug("getLocalHash app={}", appName);
        try {
            // Dont need bloom filters because we wont be pushing
            HttpBloomFilterHashCache blobsHashCache = null;
            HttpBloomFilterHashCache chunckFanoutHashCache = null;
            HttpBloomFilterHashCache fileFanoutHashCache = null;

            String branchPath = "/repositories/" + appName + "/" + versionName + "/";
            if (!report) {
                blobsHashCache = new HttpBloomFilterHashCache(client, branchPath, "type", "blobs-bloom");
                chunckFanoutHashCache = new HttpBloomFilterHashCache(client, branchPath, "type", "chunks-bloom");
                fileFanoutHashCache = new HttpBloomFilterHashCache(client, branchPath, "type", "files-bloom");
            }

            httpBlobStore = new HttpBlobStore(client, blobsHashCache);
            httpBlobStore.setBaseUrl("/_hashes/blobs/");

            httpHashStore = new HttpHashStore(client, chunckFanoutHashCache, fileFanoutHashCache);
            httpHashStore.setChunksBaseUrl("/_hashes/chunkFanouts/");
            httpHashStore.setFilesBasePath("/_hashes/fileFanouts/");

            MemoryLocalTripletStore s = new MemoryLocalTripletStore(localRootDir, new EventManagerImpl(), localBlobStore, localHashStore, (String rootHash) -> {
            }, null, fileSystemWatchingService, ignoresFor(localRootDir), fileHashCache);
            return s.scan();
        } catch (Exception ex) {
            log.error("Could not find local hash for " + localRootDir, ex);
            return null;
        }
    }

    private static void pause(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted", ex);
        }
    }

    private void pollForPushComplete(Long jobId, String appName, String localRootHash, String branchPath) {
        long sleepyTime = 500;
        int throttled = 0;
        PollJobResult pollRes = null;
        try {
            log.debug("PUSH Local: {}", localRootHash);
            boolean done = false;
            while (!done) {
                String url = "/tasks/?jobId=" + jobId + "&asJson";
                log.debug("poll for push result {} ...", url);
                byte[] bytes;
                try {
                    bytes = client.get(url); // response can either be in-progress, or completed. If completed will have missing objects in data
                } catch (HttpException ex) {
                    // The IDP policy limits each url per minute, and every app's poll is the same /tasks/ url
                    if (ex.getResult() != 429 || ++throttled > 12) {
                        throw ex;
                    }
                    log.debug("Polling job {} was rate limited, waiting", jobId);
                    pause(Math.min(5000L * throttled, 30000L));
                    continue;
                }
                throttled = 0;
                String res = new String(bytes);
                pollRes = parseJson(res);
                if (pollRes.isCancelled()) {
                    throw new RuntimeException("Verify and push task was cancelled: " + jobId);
                } else if (pollRes.isCompleted()) {
                    done = true;
                } else {
                    pause(sleepyTime);
                    sleepyTime = Math.min(sleepyTime * 2, 3000);
                }
            }
            if (pollRes == null) {
                throw new RuntimeException("Couldnt get a poll result");
            }
            processPushResponse(pollRes.getJobOutput(), appName, localRootHash, branchPath, jobId);

        } catch (HttpException | NotAuthorizedException | ConflictException | BadRequestException | NotFoundException ex) {
            results.errors.add(appName + " - EXCEPTION: Failed to push to " + branchPath + " because " + ex.getMessage());
            throw new RuntimeException(ex);
        }
    }

    private void processPushResponse(String res, String appName, String localRootHash, String branchPath, Long jobId) {
        JSONObject jsonRes = JSONObject.fromObject(res);

        JSONObject data = jsonRes;
        if (data != null) {
            JSONArray missingFileFanouts = getArray(data, "missingFileFanouts");    // if empty returns null
            JSONArray missingChunkFanouts = getArray(data, "missingChunkFanouts");
            JSONArray missingBlobs = getArray(data, "missingBlobs");

            if (missingBlobs != null || missingChunkFanouts != null || missingFileFanouts != null) {
                log.debug("processPushResponse: missing objects, will upload individually");
                int count = 0;
                httpHashStore.setForce(true);
                httpBlobStore.setForce(true);
                if (missingFileFanouts != null) {
                    for (Object ff : missingFileFanouts.toArray()) {
                        log.debug("Missing file fanout: {}", ff);
                        String missingHash = ff.toString();
                        Fanout f = localHashStore.getFileFanout(missingHash);
                        if (f == null) {
                            throw new RuntimeException("Could not find locally missing file fanout: " + missingHash);
                        }
                        count++;
                        httpHashStore.setFileFanout(missingHash, f.getHashes(), f.getActualContentLength());
                        log.debug("Uploaded missing file fanout");
                    }
                }

                if (missingChunkFanouts != null) {
                    for (Object ff : missingChunkFanouts.toArray()) {
                        log.debug("Missing chunk fanout: {}", ff);
                        String missingHash = ff.toString();
                        Fanout f = localHashStore.getChunkFanout(missingHash);
                        if (f == null) {
                            throw new RuntimeException("Could not find locally missing chunk fanout: " + missingHash);
                        }
                        count++;
                        httpHashStore.setChunkFanout(missingHash, f.getHashes(), f.getActualContentLength());
                        log.debug("Uploaded missing chunk fanout");
                    }
                }

                // missingBlobs
                if (missingBlobs != null) {
                    for (Object ff : missingBlobs.toArray()) {
                        log.debug("Missing blob: {}", ff);
                        String missingHash = ff.toString();
                        byte[] f = localBlobStore.getBlob(missingHash);
                        if (f == null) {
                            throw new RuntimeException("Could not find locally missing blob: " + missingHash);
                        }
                        httpBlobStore.setBlob(missingHash, f);
                        count++;
                        log.debug("Uploaded missing blob");
                    }
                }
                log.debug("Push failed: But uploaded " + count + "missing objects have been uploaded so will try again :)", res);
                if (++missingRounds > 5) {
                    results.errors.add(appName + " - the server still reported missing objects after 5 rounds of uploading them");
                    return;
                }
                push(appName, localRootHash, branchPath);
                return;
            }
        }

        log.debug("Push and verify job {} complete, no missing objects, repository {} has been updated", jobId, appName);
    }

    private PollJobResult parseJson(String res) {
        JSONObject jsonRes = JSONObject.fromObject(res);
        boolean completed = asBool(jsonRes.get("completed"));
        boolean cancelled = asBool(jsonRes.get("cancelled"));
        String jobOutput = null;
        if (jsonRes.has("jobOutput")) {
            jobOutput = jsonRes.getString("jobOutput");
        }
        return new PollJobResult(completed, cancelled, jobOutput);

    }

    private boolean asBool(Object ob) {
        if (ob == null) {
            return false;
        } else {
            return Boolean.parseBoolean(ob.toString());
        }
    }

    private Long asLong(Object v) {
        if (v == null) {
            return null;
        } else if (v instanceof Integer) {
            Integer i = (Integer) v;
            return i.longValue();
        } else if (v instanceof Long) {
            Long l = (Long) v;
            return l;
        } else {
            String s = v.toString();
            return Long.valueOf(s);
        }
    }

    private JSONArray getArray(JSONObject data, String name) {
        if (data.containsKey(name)) {
            JSONArray arr = (JSONArray) data.get(name);
            if (!arr.isEmpty()) {
                return arr;
            }
        }
        return null;
    }

    public class PollJobResult {

        private boolean completed;
        private boolean cancelled;
        private String jobOutput;

        public PollJobResult(boolean completed, boolean cancelled, String jobOutput) {
            this.completed = completed;
            this.cancelled = cancelled;
            this.jobOutput = jobOutput;
        }

        public boolean isCancelled() {
            return cancelled;
        }

        public boolean isCompleted() {
            return completed;
        }

        public String getJobOutput() {
            return jobOutput;
        }

    }

    public class AppDeployerBlobStore implements BlockingBlobStore {

        private final Host host;
        private final BlobStore local;
        private final BlobStore remote;
        private final boolean bulkUpload;
        private final BlockingQueue<BlobImpl> blobs = new ArrayBlockingQueue<>(1000);
        private final Counter transferQueueCounter = new Counter();

        private volatile boolean running = true;
        private volatile Exception transferException;
        private final LinkedBlockingQueue<Runnable> transferJobs = new LinkedBlockingQueue<>(100);
        private final ThreadPoolExecutor.CallerRunsPolicy rejectedExecutionHandler = new ThreadPoolExecutor.CallerRunsPolicy();
        private final ExecutorService transferExecutor = new ThreadPoolExecutor(5, 5, 60, TimeUnit.SECONDS, transferJobs, rejectedExecutionHandler);
        private final Thread queueProcessor;

        public AppDeployerBlobStore(Host host, BlobStore local, BlobStore remote, boolean bulkUpload) {
            this.host = host;
            this.local = local;
            this.remote = remote;
            this.bulkUpload = bulkUpload;

            queueProcessor = new Thread(() -> {
                try {
                    while (!blobs.isEmpty() || running) {
                        Set<BlobImpl> toUpload = new HashSet<>();
                        // Counted before draining, so checkComplete never sees an empty queue and no transfer while a batch is in hand
                        transferQueueCounter.up("drain");
                        try {
                            this.blobs.drainTo(toUpload, 100);
                            if (!toUpload.isEmpty()) {
                                doBulkUpload(toUpload);
                            }
                        } finally {
                            transferQueueCounter.down("drain");
                        }
                        if (toUpload.isEmpty()) {
                            Thread.sleep(300);
                        }
                    }
                    log.debug("AppDeployerBlobStore: transfer process finished");
                } catch (Exception ex) {
                    log.error("AppDeployerBlobStore: exception", ex);
                    this.transferException = ex;
                }
            });
            queueProcessor.start();
        }

        @Override
        public void setBlob(String hash, byte[] bytes) {
            if (!local.hasBlob(hash)) {
                local.setBlob(hash, bytes);
            }
            //remote.setBlob(hash, bytes);

            if (bulkUpload) {
                if (!running) {
                    throw new RuntimeException("Store is already stopped");
                }
                try {
                    blobs.put(new BlobImpl(hash, bytes));
                } catch (InterruptedException ex) {
                    throw new RuntimeException(ex);
                }
            } else {
                transferQueueCounter.up("blob");
                transferExecutor.submit(() -> {
                    log.debug("setBlob: start transfer. Count={}", transferQueueCounter.count());
                    long tm = System.currentTimeMillis();
                    try {
                        //System.out.println("upload " + dirHash);
                        remote.setBlob(hash, bytes);
                        //System.out.println("done upload " + dirHash);
                    } finally {
                        transferQueueCounter.down("blob");
                    }
                    tm = System.currentTimeMillis() - tm;
                    log.debug("Transferred blob in {} ms", tm);
                });
            }
        }

        @Override
        public byte[] getBlob(String hash) {
            byte[] arr = local.getBlob(hash);
            if (arr != null) {
                return arr;
            }
            return remote.getBlob(hash);
        }

        @Override
        public boolean hasBlob(String hash) {
            // The remote answer is a bloom filter guess; a blob it skips must still be local to answer the server's missing-objects list
            return local.hasBlob(hash) && remote.hasBlob(hash);
        }

        @Override
        public void checkComplete() throws InterruptedException {
            if (transferException != null) {
                throw new RuntimeException("Exception occured uploading blobs", transferException);
            }

            log.debug("checkComplete transferJobs={} counter={}", transferJobs.size(), transferQueueCounter.count());
            while (!this.blobs.isEmpty() || transferQueueCounter.count() > 0) {
                if (transferException != null) {
                    throw new RuntimeException("Exception occured uploading blobs", transferException);
                }
                log.debug("..waiting for blob transfers to complete. transferJobs={} remaining={} blobs={}", transferJobs.size(), transferQueueCounter.count(), this.blobs.size());
                Thread.sleep(1000);
            }
            this.running = false;
        }

        public final void doBulkUpload(Set<BlobImpl> blobss) throws IOException {
            log.debug("doBulkUpload: upload {} blobs", blobss.size());
            Path destPath = Path.path("/_hashes/blobs/").child("bulkBlobs.zip");
            transferQueueCounter.up(destPath.toString());
            transferExecutor.submit(() -> {
                try {
                    byte[] blobsZip;
                    try {
                        blobsZip = AppDeployerUtils.compressBulkBlobs(blobss);
                    } catch (IOException ex) {
                        throw new RuntimeException(ex);
                    }

                    HttpResult result;
                    try {
                        result = host.doPut(destPath, blobsZip, "application/zip");
                    } catch (Exception e) {
                        throw new RuntimeException("Error uploading zip - " + e.getMessage(), e);
                    }

                    if (result.getStatusCode() < 200 || result.getStatusCode() > 299) {
                        throw new RuntimeException("Failed to upload - " + result.getStatusCode());
                    }
                } catch (Exception ex) {
                    transferException = ex;
                    log.error("Exception in blobs transfer", ex);
                } finally {
                    transferQueueCounter.down(destPath.toString());
                    log.debug("doBulkUpload: DONE upload {} blobs; transfer count={}", blobss.size(), transferQueueCounter.count());
                }
            });
        }
    }

    public static class FanoutBean {

        String hash;
        List<String> blobHashes;
        long actualContentLength;

        public FanoutBean(String hash, List<String> blobHashes, long actualContentLength) {
            this.hash = hash;
            this.blobHashes = blobHashes;
            this.actualContentLength = actualContentLength;
        }
    }

    public class AppDeployerHashStore implements BlockingHashStore {

        private final Host host;
        private final HashStore local;
        private final HashStore remote;

        private final BlockingQueue<FanoutBean> chunkBeans = new ArrayBlockingQueue<>(1000);
        private final BlockingQueue<FanoutBean> fileBeans = new ArrayBlockingQueue<>(1000);
        private final Counter transferQueueCounter = new Counter();

        private final Set<String> addedChunkFanouts = new HashSet<>();
        private final Set<String> addedFileFanouts = new HashSet<>();

        private volatile boolean running = true;
        private volatile Exception transferException;

        private final LinkedBlockingQueue<Runnable> transferJobs = new LinkedBlockingQueue<>(100);
        private final ThreadPoolExecutor.CallerRunsPolicy rejectedExecutionHandler = new ThreadPoolExecutor.CallerRunsPolicy();
        private final ExecutorService transferExecutor = new ThreadPoolExecutor(5, 5, 60, TimeUnit.SECONDS, transferJobs, rejectedExecutionHandler);
        private final Thread queueProcessor;

        public AppDeployerHashStore(Host host, HashStore local, HashStore remote) {
            this.host = host;
            this.local = local;
            this.remote = remote;

            queueProcessor = new Thread(() -> {
                try {
                    while (running || !chunkBeans.isEmpty() || !fileBeans.isEmpty()) {

                        log.debug("HashStore queue: chunks={} files={}", chunkBeans.size(), fileBeans.size());
                        boolean didNothing = true;

                        // Counted before draining, so checkComplete never sees empty queues and no transfer while a batch is in hand
                        transferQueueCounter.up("drain");
                        try {
                            Set<FanoutBean> toUpload = new HashSet<>();
                            this.chunkBeans.drainTo(toUpload, 100);
                            if (!toUpload.isEmpty()) {
                                doBulkFanoutUpload(toUpload, true);
                                didNothing = false;
                            }

                            toUpload = new HashSet<>();
                            this.fileBeans.drainTo(toUpload, 100);
                            if (!toUpload.isEmpty()) {
                                doBulkFanoutUpload(toUpload, false);
                                didNothing = false;
                            }
                        } finally {
                            transferQueueCounter.down("drain");
                        }

                        if (didNothing) {
                            Thread.sleep(2000);
                        }
                    }
                    log.debug("AppDeployerBlobStore: transfer process finished");
                } catch (Exception ex) {
                    this.transferException = ex;
                }
            });
            queueProcessor.start();
        }

        @Override
        public void setChunkFanout(String hash, List<String> blobHashes, long actualContentLength) {
            if (addedChunkFanouts.contains(hash)) {
                return;
            }
            if (!running) {
                throw new RuntimeException("Store is already stopped");
            }
            addedChunkFanouts.add(hash);
            if (!local.hasChunk(hash)) {
                local.setChunkFanout(hash, blobHashes, actualContentLength);
            }
            if (remote.hasChunk(hash)) {
                //log.info("setChunkFanout: remote bloom filter says probably already has this chunk");
                return;
            }

            //chunkBeans.add(new FanoutBean(hash, blobHashes, actualContentLength));
            boolean didAdd = false;
            try {
                didAdd = chunkBeans.offer(new FanoutBean(hash, blobHashes, actualContentLength), 30l, TimeUnit.SECONDS);
            } catch (InterruptedException ex) {
                throw new RuntimeException(ex);
            }
            if (!didAdd) {
                throw new RuntimeException("Queue is full and i waited AGES to add it");
            }
        }

        @Override
        public void setFileFanout(String hash, List<String> fanoutHashes, long actualContentLength) {
            //log.info("setFileFanout {}", hash);
            if (addedFileFanouts.contains(hash)) {
                return;
            }
            addedFileFanouts.add(hash);
            if (!local.hasFile(hash)) {
                local.setFileFanout(hash, fanoutHashes, actualContentLength);
            }

            boolean didAdd = false;
            try {
                didAdd = fileBeans.offer(new FanoutBean(hash, fanoutHashes, actualContentLength), 30l, TimeUnit.SECONDS);
            } catch (InterruptedException ex) {
                throw new RuntimeException(ex);
            }
            if (!didAdd) {
                throw new RuntimeException("Queue is full and i waited AGES to add it");
            }
        }

        @Override
        public Fanout getFileFanout(String fileHash) {
            //log.info("getFileFanout {}", fileHash);
            return local.getFileFanout(fileHash);
        }

        @Override
        public Fanout getChunkFanout(String fanoutHash) {
            return local.getChunkFanout(fanoutHash);
        }

        @Override
        public boolean hasChunk(String fanoutHash) {
            return remote.hasChunk(fanoutHash);
        }

        @Override
        public boolean hasFile(String fileHash) {
            //log.info("hasFile {}", fileHash);
            return remote.hasFile(fileHash);
        }

        public final void doBulkFanoutUpload(Set<FanoutBean> toUpload, boolean isChunk) throws IOException {
            final Path destPath;
            if (isChunk) {
                destPath = Path.path("/_hashes/chunkFanouts/").child("fanouts.zip");
            } else {
                destPath = Path.path("/_hashes/fileFanouts/").child("fanouts.zip");
            }

            transferQueueCounter.up(destPath.toString());
            transferExecutor.submit(() -> {
                try {
                    byte[] chunksZip;
                    try {
                        chunksZip = AppDeployerUtils.compressBulkFanouts(toUpload);
                    } catch (Exception ex) {
                        throw new RuntimeException(ex);
                    }

                    HttpResult result;
                    try {
                        result = host.doPut(destPath, chunksZip, "application/zip");
                    } catch (Exception e) {
                        throw new RuntimeException("Error uploading zip - " + e.getMessage(), e);
                    }

                    if (result.getStatusCode() < 200 || result.getStatusCode() > 299) {
                        throw new RuntimeException("Failed to upload - " + result.getStatusCode());
                    } else {
                        log.debug("doBulkFanoutUpload: upload status={} destPath={}", result.getStatusCode(), destPath);
                    }
                } catch (Exception ex) {
                    transferException = ex;
                    log.error("Exception in fanouts transfer", ex);
                } finally {
                    transferQueueCounter.down(destPath.toString());
                    log.debug("doBulkUpload: DONE upload {} hashes; transfer count={}", toUpload.size(), transferQueueCounter.count());
                }
            });
            log.debug("doBulkUpload: upload {} hashes; transfer count={}", toUpload.size(), transferQueueCounter.count());
        }

        @Override
        public void checkComplete() throws InterruptedException {
            if (transferException != null) {
                throw new RuntimeException("Fanouts transfer exception", transferException);
            }
            log.debug("checkComplete transferJobs={} counter={}", transferJobs.size(), transferQueueCounter.count());
            while (!chunkBeans.isEmpty() || !fileBeans.isEmpty() || transferQueueCounter.count() > 0) {
                if (transferException != null) {
                    throw new RuntimeException("Fanouts transfer exception", transferException);
                }
                log.debug("..waiting for fanout transfers to complete. transfers in progress={} chunkQueue={} fileQueue={}", transferQueueCounter.count(), chunkBeans.size(), fileBeans.size());
                Thread.sleep(1000);
            }
            this.running = false;
        }
    }

    private class Counter {

        private List<String> list = new ArrayList<>();

        synchronized void up(String url) {
            list.add(url);
        }

        synchronized void down(String url) {
            list.remove(url);
        }

        synchronized int count() {
            return list.size();
        }
    }

    public class Results {

        private List<String> infos = new ArrayList<>();
        private List<String> warnings = new ArrayList<>();
        private List<String> errors = new ArrayList<>();

        public List<String> getErrors() {
            return errors;
        }

        public List<String> getInfos() {
            return infos;
        }

        public List<String> getWarnings() {
            return warnings;
        }
    }

}
