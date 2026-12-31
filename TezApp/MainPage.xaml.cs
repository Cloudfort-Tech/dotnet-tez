using System.Collections.ObjectModel;
using Cloudfort.Tez;

namespace TezApp
{
    public partial class MainPage : ContentPage
    {
        TezClient? _client;
        readonly ObservableCollection<PlayerDisplay> _players = new();
        IDispatcherTimer? _pollTimer;
        ulong _lastWorldVersion;

        // WASD movement state
        float _moveVx, _moveVy;
        IDispatcherTimer? _moveTimer;

        public MainPage()
        {
            InitializeComponent();
            PlayersList.ItemsSource = _players;
            SetupMovementKeys();
        }

        // ── WASD press-and-hold setup ───────────────────────────────────

        void SetupMovementKeys()
        {
            AttachHoldGesture(MoveFwdBtn, 0, 1);   // W = forward
            AttachHoldGesture(MoveLeftBtn, -1, 0);  // A = left
            AttachHoldGesture(MoveBackBtn, 0, -1);  // S = back
            AttachHoldGesture(MoveRightBtn, 1, 0);  // D = right

            // Movement send timer — fires while any direction is held
            _moveTimer = Dispatcher.CreateTimer();
            _moveTimer.Interval = TimeSpan.FromMilliseconds(33); // ~30 Hz input rate
            _moveTimer.Tick += OnMoveTick;
        }

        void AttachHoldGesture(Border btn, float vx, float vy)
        {
            var recognizer = new PointerGestureRecognizer();

            recognizer.PointerPressed += (s, e) =>
            {
                _moveVx = vx;
                _moveVy = vy;
                _moveTimer?.Start();
                btn.Background = Colors.DodgerBlue;
            };

            recognizer.PointerReleased += (s, e) =>
            {
                // Only stop if this direction is still the active one
                if (_moveVx == vx && _moveVy == vy)
                {
                    _moveVx = 0;
                    _moveVy = 0;
                    _moveTimer?.Stop();
                    // Send a zero-velocity input to stop movement
                    SendMove(0, 0);
                }
                btn.Background = Application.Current?.RequestedTheme == AppTheme.Dark
                    ? Color.FromArgb("#3A3A4A")
                    : Color.FromArgb("#DEE2E6");
            };

            // For touch devices, also handle cancel (finger slid off)
            btn.GestureRecognizers.Add(recognizer);
        }

        void OnMoveTick(object? sender, EventArgs e)
        {
            if (_moveVx != 0 || _moveVy != 0)
            {
                SendMove(_moveVx, _moveVy);
            }
        }

        void SendMove(float vx, float vy)
        {
            if (_client?.IsConnected == true)
            {
                _client.SendInput(vx, vy, 0);
            }
        }

        // ── Connection ──────────────────────────────────────────────────

        void OnConnectClicked(object? sender, EventArgs e)
        {
            var addr = ServerEntry.Text?.Trim();
            if (string.IsNullOrEmpty(addr))
            {
                Log("ERROR: Server address is required");
                return;
            }

            var room = RoomEntry.Text?.Trim();

            try
            {
                // Server runs with TEZ_AUTH_KEY, so a signed handshake token is mandatory.
                _client = TezClient.Connect(addr, room: string.IsNullOrEmpty(room) ? null : room, token: DevToken.Mint());
                _client.OnEvent = OnTezEvent;

                Log($"Connecting to {addr}...");
                UpdateStatus("Connecting...", Colors.Orange);

                ConnectBtn.IsEnabled = false;
                DisconnectBtn.IsEnabled = true;

                // Start polling for world updates (events arrive via OnEvent)
                StartPolling();
            }
            catch (Exception ex)
            {
                Log($"ERROR: {ex.Message}");
                UpdateStatus("Failed", Colors.Red);
                ConnectBtn.IsEnabled = true;
                DisconnectBtn.IsEnabled = false;
            }
        }

        void OnDisconnectClicked(object? sender, EventArgs e)
        {
            Disconnect();
        }

        void Disconnect()
        {
            StopPolling();
            _moveTimer?.Stop();
            _moveVx = 0;
            _moveVy = 0;

            _client?.Dispose();
            _client = null;

            UpdateStatus("Disconnected", Colors.Gray);
            PeerIdLabel.IsVisible = false;
            RttLabel.IsVisible = false;
            _players.Clear();
            _lastWorldVersion = 0;
            PlayerCountLabel.Text = "0 players";

            SetSendEnabled(false);
            ConnectBtn.IsEnabled = true;
            DisconnectBtn.IsEnabled = false;

            Log("Disconnected");
        }

        // ── Event handling ──────────────────────────────────────────────

        void OnTezEvent(ClientEvent ev)
        {
            MainThread.BeginInvokeOnMainThread(() =>
            {
                switch (ev)
                {
                    case ClientEvent.Connected c:
                        Log($"Connected! Peer={c.PeerId}, TickRate={c.TickRate}");
                        UpdateStatus("Connected", Colors.Green);
                        PeerIdLabel.Text = $"Peer: {c.PeerId}";
                        PeerIdLabel.IsVisible = true;
                        break;

                    case ClientEvent.RoomJoined r:
                        Log($"Joined room {r.Room}");
                        SetSendEnabled(true);
                        break;

                    case ClientEvent.JoinFailed jf:
                        Log($"Could not join room {jf.Room} (full or unreachable)");
                        break;

                    case ClientEvent.Redirected rd:
                        Log($"Redirecting to {rd.Addr}...");
                        UpdateStatus("Redirecting...", Colors.Orange);
                        break;

                    case ClientEvent.Disconnected d:
                        Log($"Disconnected: {d.Reason}");
                        UpdateStatus($"Disconnected ({d.Reason})", Colors.Red);
                        SetSendEnabled(false);
                        break;

                    case ClientEvent.Reconnecting rc:
                        Log($"Reconnecting... attempt {rc.Attempt}");
                        UpdateStatus($"Reconnecting (#{rc.Attempt})", Colors.Orange);
                        SetSendEnabled(false);
                        break;

                    case ClientEvent.Game g:
                        HandleGameEvent(g.Event);
                        break;

                    case ClientEvent.RttMicros rtt:
                        RttLabel.Text = $"RTT: {rtt.Micros / 1000.0:F1}ms";
                        RttLabel.IsVisible = true;
                        break;
                }
            });
        }

        void HandleGameEvent(GameEvent ev)
        {
            switch (ev)
            {
                case GameEvent.Joined j:
                    Log($"Player {j.Peer} joined room {j.Room}");
                    break;

                case GameEvent.Left l:
                    Log($"Player {l.Peer} left room {l.Room} ({l.Reason})");
                    break;

                case GameEvent.Action a:
                    Log($"Action from {a.Peer}: kind={a.Kind}, target={a.Target}");
                    break;

                case GameEvent.Chat c:
                    Log($"[Chat] Peer {c.Peer}: {c.Text}");
                    break;

                case GameEvent.Custom cu:
                    Log($"Custom from {cu.Peer}: kind={cu.Kind}, {cu.Data.Length} bytes");
                    break;
            }
        }

        // ── Polling ─────────────────────────────────────────────────────

        void StartPolling()
        {
            _pollTimer = Dispatcher.CreateTimer();
            _pollTimer.Interval = TimeSpan.FromMilliseconds(50); // 20 Hz
            _pollTimer.Tick += OnPollTick;
            _pollTimer.Start();
        }

        void StopPolling()
        {
            _pollTimer?.Stop();
            _pollTimer = null;
        }

        void OnPollTick(object? sender, EventArgs e)
        {
            if (_client == null) return;

            // Only rebuild the player list when the world actually changed
            UpdateWorldMirror();
        }

        void UpdateWorldMirror()
        {
            if (_client == null) return;

            // Version first: a change in between is then picked up next tick.
            var version = _client.WorldVersion;
            var world = _client.World;

            // Skip update if nothing changed since last tick
            if (version == _lastWorldVersion) return;
            _lastWorldVersion = version;

            _players.Clear();
            foreach (var (peer, state) in world)
            {
                _players.Add(new PlayerDisplay
                {
                    Peer = $"#{peer}",
                    Position = $"({state.Pos.X:F1}, {state.Pos.Y:F1})",
                    Facing = $"{state.Facing:F2} rad",
                });
            }
            PlayerCountLabel.Text = $"{world.Count} player{(world.Count != 1 ? "s" : "")}";
        }

        // ── Send actions ────────────────────────────────────────────────

        void OnSendChatClicked(object? sender, EventArgs e)
        {
            var text = ChatEntry.Text?.Trim();
            if (!string.IsNullOrEmpty(text) && _client?.IsConnected == true)
            {
                try
                {
                    _client.SendChat(text);
                }
                catch (ArgumentException ex) // longer than one datagram
                {
                    Log($"ERROR: {ex.Message}");
                    return;
                }
                Log($"Sent chat: {text}");
                ChatEntry.Text = "";
            }
        }

        void OnSendActionClicked(object? sender, EventArgs e)
        {
            if (_client?.IsConnected == true)
            {
                _client.SendAction(1);
                Log("Sent action (kind=1)");
            }
        }

        void OnClearLog(object? sender, EventArgs e)
        {
            LogEditor.Text = "";
        }

        // ── Helpers ─────────────────────────────────────────────────────

        void UpdateStatus(string text, Color color)
        {
            StatusLabel.Text = text;
            StatusLabel.TextColor = color;
        }

        void SetSendEnabled(bool enabled)
        {
            SendChatBtn.IsEnabled = enabled;
            SendActionBtn.IsEnabled = enabled;
        }

        void Log(string message)
        {
            var timestamp = DateTime.Now.ToString("HH:mm:ss");
            var line = $"[{timestamp}] {message}\n";
            LogEditor.Text += line;

            // Auto-scroll to bottom
            MainThread.BeginInvokeOnMainThread(() =>
            {
                LogEditor.CursorPosition = LogEditor.Text.Length;
            });
        }
    }

    class PlayerDisplay
    {
        public string Peer { get; set; } = "";
        public string Position { get; set; } = "";
        public string Facing { get; set; } = "";
    }
}
