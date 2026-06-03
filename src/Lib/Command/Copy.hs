module Lib.Command.Copy (copy,speedTest,BufferConfig(..),defaultBufferConfig,RetryConfig(..),defaultRetryConfig,mkRetryConfig) where
import qualified Control.Exception     as Ex
import           Control.Concurrent    (threadDelay)
import           Control.Monad         (when)
import qualified Data.ByteString.Char8 as BS
import qualified Data.ByteString.Lazy.Char8 as BLC
import           Data.Char             (isSpace)
import           Data.List             (intercalate, isInfixOf)
import qualified Data.Map.Strict       as Map
import           System.Exit           (ExitCode (..))
import           Lib.Common            (Remotable, SSHSpec, remotable, thing, yes, Src, Dst,
                                        Should, should, SendCompressed, SendRaw, 
                                        DryRun, OperateRecursively, ForceFullSend, BeVerbose,
                                        UseFreeBSDMode)
import           Lib.Command.List      (list)
import           Lib.Progress          (printProgress)
import           Lib.ZFS               (FilesystemName, ObjSet,
                                        SnapshotName (..), SnapshotIdentifier(..), byDate, presentIn,
                                        single, snapshots, withFS, rehome)
import           System.IO             (Handle, hClose)
import qualified System.Process.Typed  as P
import           Data.Bifunctor        (first)
import qualified Control.Concurrent.Async as Async
import qualified Control.Concurrent.Chan.Unagi.Bounded as Chan

data BufferConfig = BufferConfig {maxSegs :: Int} deriving Show
defaultBufferConfig :: BufferConfig
defaultBufferConfig = BufferConfig {maxSegs = 16}

-- | How to react to an interrupted transfer. We retry up to 'maxAttempts'
-- times, sleeping 'baseDelaySeconds' * 2^(attempt-1) seconds (capped at
-- 'maxDelaySeconds') between attempts, resuming via a ZFS resume token when one
-- is available.
data RetryConfig = RetryConfig
    { maxAttempts      :: Int
    , baseDelaySeconds :: Int
    , maxDelaySeconds  :: Int
    } deriving Show

defaultRetryConfig :: RetryConfig
defaultRetryConfig = RetryConfig {maxAttempts = 5, baseDelaySeconds = 1, maxDelaySeconds = 30}

mkRetryConfig :: Maybe Int -> Maybe Int -> RetryConfig
mkRetryConfig mAttempts mBase = defaultRetryConfig
    { maxAttempts      = maybe (maxAttempts defaultRetryConfig) (max 1) mAttempts
    , baseDelaySeconds = maybe (baseDelaySeconds defaultRetryConfig) (max 0) mBase
    }

-- | Backoff delay (in seconds) to wait before the @n@th attempt's retry.
delaySeconds :: RetryConfig -> Int -> Int
delaySeconds cfg n = min (maxDelaySeconds cfg) (baseDelaySeconds cfg * (2 ^ min 20 (n - 1)))

copy :: Remotable (FilesystemName Src) ->  Remotable (FilesystemName Dst) 
     -> Should SendCompressed -> Should SendRaw -> Should DryRun -> Should BeVerbose
     -> (forall sys . SnapshotName sys -> Bool) -> Should OperateRecursively
     -> Should ForceFullSend -> BufferConfig -> Maybe BufferConfig -> RetryConfig -> Should UseFreeBSDMode -> IO ()
copy src dst sendCompressed sendRaw dryRun verbose excluding recursive sendFull bufferConfig remoteBufferCfg retryConfig freebsd = do
    let srcRemote = remotable Nothing Just src
        dstRemote = remotable Nothing Just dst
    srcSnaps <- either Ex.throw (return . snapshots . maybe [] id) =<< list verbose (Just $ thing src) srcRemote excluding freebsd
    dstSnaps <- either Ex.throw (return . snapshots . maybe [] id) =<< list verbose (Just $ thing dst) dstRemote excluding freebsd
    originalPlan <- either Ex.throw return $ copyPlan (thing src) (withFS (thing src) srcSnaps) (thing dst) (withFS (thing dst) dstSnaps)
    plan <- if should @ForceFullSend sendFull 
                then fullify originalPlan <$ 
                     putStrLn "Unconditionally sending full snapshot. \
                              \This will probably fail, because you'll need remove destination snapshots, \
                              \but that's dangerous so I'm not doing it for you." 
                else return originalPlan
    if should @DryRun dryRun
        then putStrLn (showShell srcRemote dstRemote (SendOptions sendCompressed sendRaw) recursive remoteBufferCfg plan) 
        else executeCopyPlan verbose srcRemote dstRemote (SendOptions sendCompressed sendRaw) plan recursive bufferConfig remoteBufferCfg retryConfig

newtype Buffered = Buffered Int
instance Show Buffered where
    show (Buffered i) = "Bufferred writes: ~" ++ show i

oneStep :: Should BeVerbose -> BufferConfig -> (Int -> Buffered -> IO ()) -> P.ProcessConfig () Handle () ->  P.ProcessConfig Handle () () -> IO ()
oneStep verbose bufferCfg progress sndProc rcvProc = do
    when (should @BeVerbose verbose) $ print sndProc
    when (should @BeVerbose verbose) $ print rcvProc
    P.withProcessWait_ rcvProc $ \rcv ->
        P.withProcessWait_ sndProc $ \send -> do
            (writeChan, readChan) <- Chan.newChan (maxSegs bufferCfg)
            let getBuffered = Buffered <$> Chan.estimatedLength writeChan
            writer <- Async.async $ do
                let sndHdl = P.getStdout send
                let go = do
                        chunk <- BS.hGetSome sndHdl 0x20000
                        Chan.writeChan writeChan chunk
                        if BS.null chunk
                            then return ()
                            else do
                                progress 0 =<< getBuffered
                                go 
                go
            reader <- Async.async $ do
                let rcvHdl = P.getStdin rcv
                let go = do
                        chunk <- Chan.readChan readChan
                        BS.hPut rcvHdl chunk
                        if BS.null chunk
                            then hClose rcvHdl
                            else do
                                progress (BS.length chunk) =<< getBuffered
                                go
                go
            ((),()) <- Async.waitBoth reader writer
            return ()

executeCopyPlan :: Should BeVerbose -> Maybe SSHSpec -> Maybe SSHSpec -> SendOptions -> CopyPlan -> Should OperateRecursively -> BufferConfig -> Maybe BufferConfig -> RetryConfig -> IO ()
executeCopyPlan verbose sndSpec rcvSpec sndOpts plan recursive bufferConfig remoteBufferConfig retryConfig = case plan of
    CopyNada -> putStrLn "Nothing to do"
    FullCopy snap dstFs -> goWith Nothing snap dstFs
    Incremental start stop dstFs -> goWith (Just start) stop dstFs
    where
    mkSndProc (exe,args) = P.setStdin P.closed $ P.setStdout P.createPipe $ P.proc exe args
    mkRcvProc (exe,args) = P.setStdout P.closed $ P.setStdin P.createPipe $ P.proc exe args
    goWith start stop dstFs = do
        let initialSnd = mkSndProc (sendCommand sndSpec sndOpts start stop recursive)
            initialRcv = mkRcvProc $ case start of
                Nothing         -> recCommand rcvSpec (stop `sameSnapshotOn` dstFs) remoteBufferConfig
                Just _startSnap -> recCommand rcvSpec dstFs remoteBufferConfig -- No need to specify the receiving snapshot name, since we're doing an incremental send
            -- When resuming, the partial state lives on the destination filesystem,
            -- so we receive into the filesystem and let the resume token drive the send.
            resumeRcv = mkRcvProc (recCommand rcvSpec dstFs remoteBufferConfig)
        printProgress ("Copying to " ++ show dstFs) (Buffered 0) $ \progress -> do
            let attempt n sndProc rcvProc = do
                    result <- Ex.try (oneStep verbose bufferConfig progress sndProc rcvProc)
                    case result of
                        Right () -> return ()
                        Left err
                            -- Don't retry Ctrl-C / thread-kill / out-of-memory.
                            | Just (_ :: Ex.AsyncException) <- Ex.fromException err -> Ex.throwIO err
                            | n >= maxAttempts retryConfig -> do
                                putStrLn $ "Transfer failed after " ++ show n ++ " attempt(s), giving up."
                                Ex.throwIO err
                            | otherwise -> do
                                let secs = delaySeconds retryConfig n
                                putStrLn $ "Transfer attempt " ++ show n ++ " of " ++ show (maxAttempts retryConfig) ++ " failed: " ++ show err
                                putStrLn $ "Reconnecting in " ++ show secs ++ "s..."
                                threadDelay (secs * 1000000)
                                mResume <- resumeSend sndSpec rcvSpec dstFs stop
                                case mResume of
                                    Just sndCmd -> do
                                        putStrLn "Found matching ZFS resume token; continuing where we left off."
                                        attempt (n + 1) (mkSndProc sndCmd) resumeRcv
                                    Nothing -> do
                                        putStrLn "No usable resume token; restarting this transfer from the beginning."
                                        attempt (n + 1) initialSnd initialRcv
            attempt (1 :: Int) initialSnd initialRcv

-- | After an interrupted transfer, look for a ZFS resume token on the destination
-- filesystem and verify (via a `zfs send -nvt` dry run on the source) that it really
-- corresponds to the snapshot we intend to send before trusting it. Returns the
-- `zfs send -t <token>` command to continue, or Nothing if there's no usable token.
resumeSend :: Maybe SSHSpec -> Maybe SSHSpec -> FilesystemName Dst -> SnapshotName Src -> IO (Maybe (String, [String]))
resumeSend sndSpec rcvSpec dstFs expected = do
    mToken <- queryResumeToken rcvSpec dstFs
    case mToken of
        Nothing    -> return Nothing
        Just token -> do
            matches <- tokenMatches sndSpec token expected
            return $ if matches then Just (sendResumeCommand sndSpec token) else Nothing

-- | Read the @receive_resume_token@ property off the destination filesystem.
-- Returns Nothing if the property is absent ("-"), empty, or the query fails.
queryResumeToken :: Maybe SSHSpec -> FilesystemName Dst -> IO (Maybe String)
queryResumeToken ssh dstFs = do
    let getArgs = ["get", "-Hp", "-o", "value", "receive_resume_token", show dstFs]
        (exe,args) = case ssh of
            Nothing   -> ("zfs", getArgs)
            Just spec -> ("ssh", [show spec, "zfs"] ++ getArgs)
    (ec, out, _err) <- P.readProcess (P.setStdin P.nullStream $ P.proc exe args)
    let val = trim (BLC.unpack out)
    return $ case ec of
        ExitSuccess | not (null val), val /= "-" -> Just val
        _                                        -> Nothing

-- | Decode the resume token with a `zfs send -n -v -t` dry run on the source and
-- confirm the token's @toname@ is exactly the snapshot we want to send. This both
-- validates the token (the dry run fails on a bad/foreign token) and guards against
-- resuming a stale token left over from a transfer of some other snapshot.
tokenMatches :: Maybe SSHSpec -> String -> SnapshotName Src -> IO Bool
tokenMatches ssh token expected = do
    let dryArgs = ["send", "-n", "-v", "-t", token]
        (exe,args) = case ssh of
            Nothing   -> ("zfs", dryArgs)
            Just spec -> ("ssh", [show spec, "zfs"] ++ dryArgs)
    (ec, _out, err) <- P.readProcess (P.setStdin P.nullStream $ P.proc exe args)
    return $ case ec of
        ExitSuccess -> tokenToName (BLC.unpack err) == Just (show expected)
        _           -> False

sendResumeCommand :: Maybe SSHSpec -> String -> (String, [String])
sendResumeCommand ssh token = case ssh of
    Nothing   -> ("zfs", ["send", "-t", token])
    Just spec -> ("ssh", [show spec, "zfs", "send", "-t", token])

-- | Pull the @toname = pool/fs@@snap@ value out of `zfs send -nvt` dry-run output.
tokenToName :: String -> Maybe String
tokenToName out = case [ trim (drop 1 (dropWhile (/= '=') l)) | l <- lines out, "toname" `isInfixOf` l ] of
    (name:_) -> Just name
    []       -> Nothing

trim :: String -> String
trim = f . f where f = reverse . dropWhile isSpace

sendArgs :: SendOptions -> Maybe (SnapshotIdentifier Src) -> SnapshotName Src -> Should OperateRecursively -> [String]
sendArgs opts start stop recursively = ["send"] ++ sendOptArgs opts ++ (if should @OperateRecursively recursively then ["-R"] else []) ++ case start of
        Just startFs -> ["-I", show startFs, show stop]
        Nothing -> [show stop]


data CopyPlan
    = CopyNada
    | FullCopy (SnapshotName Src) (FilesystemName Dst)
    | Incremental (SnapshotIdentifier Src) (SnapshotName Src) (FilesystemName Dst)

sameSnapshotOn :: SnapshotName Src -> FilesystemName Dst -> SnapshotName Dst
srcSnap `sameSnapshotOn` dstFs = SnapshotName dstFs (rehome $ snapshotNameOf srcSnap)

fullify :: CopyPlan -> CopyPlan
fullify (Incremental _startSnap stopSnap dstFs) = FullCopy stopSnap dstFs
fullify plan = plan

sendCommand :: Maybe SSHSpec -> SendOptions -> Maybe (SnapshotIdentifier Src) -> SnapshotName Src -> Should OperateRecursively -> (String, [String])
sendCommand ssh opts start stop recursively = case ssh of
    Nothing   -> ("zfs", sendArgs opts start stop recursively)
    Just spec -> ("ssh", [show spec, "zfs"] ++ sendArgs opts start stop recursively)

recCommand :: Show (target Dst) => Maybe SSHSpec -> target Dst -> Maybe BufferConfig -> (String, [String])
recCommand ssh target remoteBufferConfig = case ssh of
    Nothing   -> ("zfs", ["receive", "-s", "-u", show target])
    Just spec -> case remoteBufferConfig of
        Nothing -> ("ssh", [show spec, "zfs", "receive", "-s", "-u", show target])
        Just (BufferConfig size) -> ("ssh", [show spec, "zfs-backup", "receive", "--receive-to", show target, "--transfer-buffer-count", show size])

data SendOptions = SendOptions (Should SendCompressed) (Should SendRaw)
    
sendOptArgs :: SendOptions -> [String]
sendOptArgs (SendOptions compressed raw)  =
    if should @SendCompressed compressed then ["--compressed"] else []
    ++ if should @SendRaw raw then ["--raw"] else []


formatCommand :: (String, [String]) -> String
formatCommand (cmd, args) = intercalate " " (cmd : args)

showShell :: Maybe SSHSpec -> Maybe SSHSpec -> SendOptions ->  Should OperateRecursively -> Maybe BufferConfig -> CopyPlan -> String
showShell _ _ _ _ _ CopyNada = "# nothing to do #"
showShell send rcv opts recursively remoteBufferConfig (FullCopy snap dstFs) = formatCommand (sendCommand send opts Nothing snap recursively) ++ " | pv | " ++ formatCommand (recCommand rcv (snap `sameSnapshotOn` dstFs) remoteBufferConfig)
showShell send rcv opts recursively remoteBufferConfig (Incremental start stop dstFs)
    = formatCommand (sendCommand send opts (Just start) stop recursively) ++ " | pv | " ++
      formatCommand (recCommand rcv dstFs remoteBufferConfig) ++ "\n"
        
prettyPlan :: CopyPlan -> String
prettyPlan CopyNada = "Do Nothing"
prettyPlan (FullCopy name _dstFs) = "Full copy: " ++ show name
prettyPlan (Incremental start stop _dstFs) = "Incremental copy. Starting from " ++ show start ++ " on dest to " ++ show stop

instance Show CopyPlan where
    show = prettyPlan


data CopyError = MustRollback (SnapshotName Dst) | NoSharedSnaps | NoSourceSnaps | AmbiguityError String | DateInconsistency (SnapshotName Src) (SnapshotName Dst) deriving (Ex.Exception)
instance Show CopyError where
    show (MustRollback snap) = 
        let issue = "Error: Most recent snap(s) on destination don't exist on source. "
            help = "Solution: on dest, run: zfs rollback -r " ++ show snap
            notice = " on destination. This will destroy more recent snaps on destination."
        in issue ++ help ++ notice
    show NoSharedSnaps = "There are no snaps that exist on both source and destination"
    show NoSourceSnaps = "Error: Snaphots exist on dest, but not source"
    show (AmbiguityError str) = str
    show (DateInconsistency src dst) = 
        "Error: There is a mismatch in date values. The source thinks " ++ show src 
        ++ " is the latest shared snap, but the dest thinks " ++ show dst
        ++ " is the latest shared snap"



copyPlan :: FilesystemName Src -> ObjSet (SnapshotIdentifier Src) -> FilesystemName Dst -> ObjSet (SnapshotIdentifier Dst) -> Either CopyError CopyPlan
copyPlan srcFS src dstFS dst =
    case Map.lookupMax dstByDate of
            Nothing -> case Map.lookupMax srcByDate  of
                Nothing -> Right CopyNada -- No backups to copy over!
                Just (_date, srcSnaps) -> do
                    (_guid,name) <- first AmbiguityError $ single srcSnaps
                    Right (FullCopy (SnapshotName srcFS name) dstFS)
            Just (_latestDstDate, dstSnaps) ->  do
                (latestDstGUID, _latestDstName) <- first AmbiguityError $ single dstSnaps
                (latestSrcGUID, latestSrcName) <- case Map.lookupMax srcByDate  of
                    Nothing -> Left NoSourceSnaps
                    Just (_date, srcSnaps) -> first AmbiguityError $ single srcSnaps
                let latests = (,) <$> Map.lookupMax (byDate (src `presentIn` dst))
                                  <*> Map.lookupMax (byDate (dst `presentIn` src))
                (latestBothGUID, latestBothSrcName, latestBothDstName) <- case latests of
                    Nothing -> Left NoSharedSnaps
                    Just ((_srcDate, bothSrcSnaps), (_dstDate, bothDstSnaps)) -> do
                        (srcSharedGUID, srcSharedName) <- first AmbiguityError $ single bothSrcSnaps
                        (dstSharedGUID, dstSharedName) <- first AmbiguityError $ single bothDstSnaps
                        when (srcSharedGUID /= dstSharedGUID) $ Left $ 
                            DateInconsistency (SnapshotName srcFS srcSharedName) (SnapshotName dstFS dstSharedName)
                        return (srcSharedGUID, srcSharedName, dstSharedName)
                when (latestDstGUID /= latestBothGUID) $ Left $ MustRollback $ SnapshotName dstFS latestBothDstName 
                if latestDstGUID == latestSrcGUID
                    then Right CopyNada
                    else Right $ Incremental latestBothSrcName (SnapshotName srcFS latestSrcName) dstFS
    where
    srcByDate = byDate src
    dstByDate = byDate dst

speedTest :: IO ()
speedTest = printProgress "Speed test" (Buffered 0) $ \update -> do
    let sndProc = P.setStdin P.closed $ P.setStdout P.createPipe $ "dd bs=1m if=/dev/zero count=10000"
    let rcvProc = P.setStdin P.createPipe $ "dd bs=1m of=/dev/null"
    oneStep (yes @BeVerbose) defaultBufferConfig update sndProc rcvProc

