using Microsoft.Extensions.Logging;
using Opc.Ua;
using Opc.Ua.Server;

namespace LunaLink.OpcUa;

using NodeState = Opc.Ua.NodeState;

/// <summary>
/// The OPC UA address space of LunaLink: Objects/LunaLink/&lt;NodeId&gt;/&lt;path segments&gt;/&lt;Tag&gt;, plus per node
/// an <c>Online</c> and a <c>LastSeen</c> variable. All state is guarded by the node manager <c>Lock</c>.
/// </summary>
internal sealed class LunaLinkNodeManager : CustomNodeManager2
{
    public const string NamespaceUri = "urn:lunasoft:lunalink:opcua";

    private readonly LunaLinkNodeTracker _tracker;
    private readonly LunaLinkOpcUaOptions _options;
    private readonly ILogger _logger;
    private readonly Dictionary<string, NodeEntry> _nodes = new(StringComparer.Ordinal);
    private readonly Dictionary<NodeId, TagEntry> _tagsByNodeId = new();
    private FolderState? _root;

    public LunaLinkNodeManager(IServerInternal server, ApplicationConfiguration configuration,
        LunaLinkNodeTracker tracker, LunaLinkOpcUaOptions options, ILogger logger)
        : base(server, configuration, NamespaceUri)
    {
        _tracker = tracker;
        _options = options;
        _logger = logger;
    }

    private sealed class NodeEntry
    {
        public required string NodeId;
        public required BaseObjectState Object;
        public required BaseDataVariableState Online;
        public required BaseDataVariableState LastSeen;
        public readonly Dictionary<string, FolderState> Folders = new(StringComparer.Ordinal);
        public readonly Dictionary<string, TagEntry> TagsByPath = new(StringComparer.Ordinal);
        public readonly Dictionary<Guid, TagEntry> TagsById = new();
        public readonly Dictionary<Guid, LunaLinkDataPoint> Pending = new();
        public bool DiscoveryComplete;
        public bool IsOnline;
    }

    private sealed class TagEntry
    {
        public required string NodeId;
        public required string Path;
        public required Guid Id;
        public required BaseDataVariableState Variable;
        public LunaLinkDataType? DataType;
        public string? Name;
        public bool Writable;
    }

    public override void CreateAddressSpace(IDictionary<NodeId, IList<IReference>> externalReferences)
    {
        lock (Lock)
        {
            if (!externalReferences.TryGetValue(ObjectIds.ObjectsFolder, out var references))
                externalReferences[ObjectIds.ObjectsFolder] = references = new List<IReference>();

            var root = new FolderState(null)
            {
                SymbolicName = _options.RootFolderName,
                ReferenceTypeId = ReferenceTypes.Organizes,
                TypeDefinitionId = ObjectTypeIds.FolderType,
                NodeId = StringId("LunaLink"),
                BrowseName = new QualifiedName(_options.RootFolderName, NamespaceIndex),
                DisplayName = new LocalizedText(_options.RootFolderName),
                Description = new LocalizedText("Nodes connected to the LunaLink master."),
                WriteMask = AttributeWriteMask.None,
                UserWriteMask = AttributeWriteMask.None,
                EventNotifier = EventNotifiers.None
            };
            root.AddReference(ReferenceTypes.Organizes, true, ObjectIds.ObjectsFolder);
            references.Add(new NodeStateReference(ReferenceTypes.Organizes, false, root.NodeId));
            _root = root;
            AddPredefinedNode(SystemContext, root);
        }
    }

    private NodeId StringId(string id) => new(id, NamespaceIndex);

    // ---- node level ----------------------------------------------------------------------------------------------

    private NodeEntry EnsureNode(string nodeId, string? displayName)
    {
        if (_nodes.TryGetValue(nodeId, out var existing))
        {
            if (!string.IsNullOrEmpty(displayName) && displayName != nodeId && existing.Object.Description?.Text != displayName)
            {
                existing.Object.Description = new LocalizedText(displayName);
                existing.Object.ClearChangeMasks(SystemContext, false);
            }
            return existing;
        }

        var baseId = "LunaLink/" + nodeId;
        var obj = new BaseObjectState(_root)
        {
            SymbolicName = nodeId,
            ReferenceTypeId = ReferenceTypes.Organizes,
            TypeDefinitionId = ObjectTypeIds.BaseObjectType,
            NodeId = StringId(baseId),
            BrowseName = new QualifiedName(nodeId, NamespaceIndex),
            DisplayName = new LocalizedText(nodeId),
            Description = string.IsNullOrEmpty(displayName) ? null : new LocalizedText(displayName),
            WriteMask = AttributeWriteMask.None,
            UserWriteMask = AttributeWriteMask.None,
            EventNotifier = EventNotifiers.None
        };
        var online = NewVariable(obj, "Online", baseId + "#Online", DataTypeIds.Boolean, ValueRanks.Scalar, writable: false,
            "True while the node is connected to the master.");
        online.Value = false;
        online.StatusCode = StatusCodes.Good;
        var lastSeen = NewVariable(obj, "LastSeen", baseId + "#LastSeen", DataTypeIds.DateTime, ValueRanks.Scalar, writable: false,
            "When the master last heard from the node (UTC).");
        lastSeen.Value = DateTime.MinValue;
        lastSeen.StatusCode = StatusCodes.BadWaitingForInitialData;
        obj.AddChild(online);
        obj.AddChild(lastSeen);

        _root!.AddChild(obj);
        AddPredefinedNode(SystemContext, obj);
        _root.ClearChangeMasks(SystemContext, false);

        var entry = new NodeEntry { NodeId = nodeId, Object = obj, Online = online, LastSeen = lastSeen };
        _nodes[nodeId] = entry;
        return entry;
    }

    /// <summary>Sets the Online and LastSeen variables of a node and, on going offline, marks its tags NotConnected.</summary>
    public void SetNodeOnline(string nodeId, string? nodeName, bool online, DateTime lastSeenUtc)
    {
        lock (Lock)
        {
            var node = EnsureNode(nodeId, nodeName);
            var changed = node.IsOnline != online;
            node.IsOnline = online;
            node.Online.Value = online;
            node.Online.StatusCode = StatusCodes.Good;
            node.Online.Timestamp = DateTime.UtcNow;
            node.Online.ClearChangeMasks(SystemContext, false);
            SetLastSeen(node, lastSeenUtc);

            if (changed && !online)
            {
                // The OPC UA stack hides the value of a Bad variable from clients, so an outage is reported as
                // Uncertain_LastUsableValue: the last value stays readable and its quality shows it is no longer updated.
                foreach (var tag in node.TagsByPath.Values)
                {
                    var v = tag.Variable;
                    if (v.Value != null && v.StatusCode != StatusCodes.UncertainLastUsableValue)
                    {
                        v.StatusCode = StatusCodes.UncertainLastUsableValue;
                        v.ClearChangeMasks(SystemContext, false);
                    }
                }
            }
        }
    }

    public void TouchLastSeen(string nodeId, DateTime utc)
    {
        lock (Lock)
        {
            if (_nodes.TryGetValue(nodeId, out var node)) SetLastSeen(node, utc);
        }
    }

    private void SetLastSeen(NodeEntry node, DateTime utc)
    {
        node.LastSeen.Value = utc;
        node.LastSeen.StatusCode = StatusCodes.Good;
        node.LastSeen.Timestamp = DateTime.UtcNow;
        node.LastSeen.ClearChangeMasks(SystemContext, false);
    }

    /// <summary>Marks discovery as started again (a refresh): unknown tags wait for the inventory again.</summary>
    public void BeginDiscovery(string nodeId)
    {
        lock (Lock)
        {
            if (_nodes.TryGetValue(nodeId, out var node)) node.DiscoveryComplete = false;
        }
    }

    // ---- inventory -------------------------------------------------------------------------------------------------

    /// <summary>Creates or updates the variables of a node from its tag inventory, then applies values that arrived early.</summary>
    public void ApplyInventory(string nodeId, IEnumerable<LunaLinkTagInventory> inventory)
    {
        lock (Lock)
        {
            var node = EnsureNode(nodeId, null);
            foreach (var inv in inventory)
            {
                try { UpsertTag(node, inv); }
                catch (Exception ex) { _logger.LogWarning(ex, "LunaLink OPC UA: tag '{Tag}' of node '{NodeId}' could not be added.", inv.Path ?? inv.Name, nodeId); }
            }
            CompleteDiscoveryLocked(node);
        }
    }

    /// <summary>Discovery is over (successfully or not): values that had no variable yet get one named after the tag.</summary>
    public void CompleteDiscovery(string nodeId)
    {
        lock (Lock)
        {
            if (_nodes.TryGetValue(nodeId, out var node)) CompleteDiscoveryLocked(node);
        }
    }

    private void CompleteDiscoveryLocked(NodeEntry node)
    {
        node.DiscoveryComplete = true;
        if (node.Pending.Count == 0) return;
        var pending = node.Pending.Values.ToList();
        node.Pending.Clear();
        foreach (var p in pending) ApplyPointLocked(node, p);
    }

    private static string NormalizePath(string path) =>
        string.Join('/', path.Split('/', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries));

    private void UpsertTag(NodeEntry node, LunaLinkTagInventory inv)
    {
        var hasId = Guid.TryParse(inv.Id, out var id);
        var path = NormalizePath(!string.IsNullOrWhiteSpace(inv.Path) ? inv.Path! : inv.Name);
        if (path.Length == 0) path = hasId ? id.ToString() : inv.Id;
        var hasType = LunaLinkTypeMap.TryParseDataType(inv.DataType, out var type);

        TagEntry? tag = null;
        if (hasId) node.TagsById.TryGetValue(id, out tag);
        tag ??= node.TagsByPath.GetValueOrDefault(path);
        if (tag == null) tag = CreateTag(node, path, hasId ? id : Guid.Empty, hasType ? type : null, inv.Name);
        else if (hasType && tag.DataType == null)
        {
            tag.DataType = type;
            tag.Variable.DataType = LunaLinkTypeMap.DataTypeId(type);
            tag.Variable.ValueRank = LunaLinkTypeMap.ValueRank(type);
        }

        tag.Name = string.IsNullOrEmpty(inv.Name) ? tag.Name : inv.Name;
        tag.Writable = inv.Writable && _options.EnableWrites;
        var v = tag.Variable;
        v.Description = string.IsNullOrWhiteSpace(inv.Description) ? null : new LocalizedText(inv.Description);
        v.AccessLevel = v.UserAccessLevel = tag.Writable ? AccessLevels.CurrentReadOrWrite : AccessLevels.CurrentRead;

        SetEngineeringMetadata(v, inv, tag.DataType);
        v.ClearChangeMasks(SystemContext, true);
    }

    private TagEntry CreateTag(NodeEntry node, string path, Guid id, LunaLinkDataType? type, string? name)
    {
        var segments = path.Split('/');
        NodeState parent = node.Object;
        var key = "";
        for (var i = 0; i < segments.Length - 1; i++)
        {
            key = key.Length == 0 ? segments[i] : key + "/" + segments[i];
            if (!node.Folders.TryGetValue(key, out var folder))
            {
                folder = new FolderState(parent)
                {
                    SymbolicName = segments[i],
                    ReferenceTypeId = ReferenceTypes.Organizes,
                    TypeDefinitionId = ObjectTypeIds.FolderType,
                    NodeId = StringId($"LunaLink/{node.NodeId}/{key}"),
                    BrowseName = new QualifiedName(segments[i], NamespaceIndex),
                    DisplayName = new LocalizedText(segments[i]),
                    WriteMask = AttributeWriteMask.None,
                    UserWriteMask = AttributeWriteMask.None,
                    EventNotifier = EventNotifiers.None
                };
                parent.AddChild(folder);
                AddPredefinedNode(SystemContext, folder);
                parent.ClearChangeMasks(SystemContext, false);
                node.Folders[key] = folder;
            }
            parent = folder;
        }

        var leaf = segments[^1];
        var nodeIdText = $"LunaLink/{node.NodeId}/{path}";
        var dataType = type.HasValue ? LunaLinkTypeMap.DataTypeId(type.Value) : DataTypeIds.BaseDataType;
        var rank = type.HasValue ? LunaLinkTypeMap.ValueRank(type.Value) : ValueRanks.Any;
        var variable = NewVariable(parent, leaf, nodeIdText, dataType, rank, writable: false, null);
        variable.StatusCode = StatusCodes.BadWaitingForInitialData;
        parent.AddChild(variable);
        AddPredefinedNode(SystemContext, variable);
        parent.ClearChangeMasks(SystemContext, false);

        var tag = new TagEntry { NodeId = node.NodeId, Path = path, Id = id, Variable = variable, DataType = type, Name = name };
        node.TagsByPath[path] = tag;
        if (id != Guid.Empty) node.TagsById[id] = tag;
        _tagsByNodeId[variable.NodeId] = tag;
        return tag;
    }

    private BaseDataVariableState NewVariable(NodeState parent, string name, string nodeId, NodeId dataType, int valueRank,
        bool writable, string? description) => new(parent)
    {
        SymbolicName = name,
        ReferenceTypeId = ReferenceTypes.Organizes,
        TypeDefinitionId = VariableTypeIds.BaseDataVariableType,
        NodeId = StringId(nodeId),
        BrowseName = new QualifiedName(name, NamespaceIndex),
        DisplayName = new LocalizedText(name),
        Description = string.IsNullOrEmpty(description) ? null : new LocalizedText(description),
        WriteMask = AttributeWriteMask.None,
        UserWriteMask = AttributeWriteMask.None,
        DataType = dataType,
        ValueRank = valueRank,
        AccessLevel = writable ? AccessLevels.CurrentReadOrWrite : AccessLevels.CurrentRead,
        UserAccessLevel = writable ? AccessLevels.CurrentReadOrWrite : AccessLevels.CurrentRead,
        MinimumSamplingInterval = MinimumSamplingIntervals.Continuous,
        Historizing = false,
        Timestamp = DateTime.UtcNow
    };

    private void SetEngineeringMetadata(BaseDataVariableState v, LunaLinkTagInventory inv, LunaLinkDataType? type)
    {
        var numeric = type.HasValue && LunaLinkTypeMap.IsNumeric(type.Value);
        if (!numeric) return;

        if (!string.IsNullOrWhiteSpace(inv.Unit))
        {
            var eu = new EUInformation
            {
                NamespaceUri = "http://www.opcfoundation.org/UA/units/un/cefact",
                UnitId = -1,
                DisplayName = new LocalizedText(inv.Unit),
                Description = new LocalizedText(inv.Unit)
            };
            SetProperty(v, BrowseNames.EngineeringUnits, DataTypeIds.EUInformation, eu);
        }

        if (inv.RangeLow.HasValue && inv.RangeHigh.HasValue)
        {
            v.TypeDefinitionId = VariableTypeIds.AnalogItemType;
            SetProperty(v, BrowseNames.EURange, DataTypeIds.Range, new Opc.Ua.Range(inv.RangeHigh.Value, inv.RangeLow.Value));
        }
    }

    private void SetProperty(BaseDataVariableState owner, string name, NodeId dataType, object value)
    {
        var existing = owner.FindChild(SystemContext, new QualifiedName(name, 0)) as BaseVariableState;
        if (existing != null)
        {
            existing.Value = value;
            existing.ClearChangeMasks(SystemContext, false);
            return;
        }
        var p = new PropertyState(owner)
        {
            SymbolicName = name,
            ReferenceTypeId = ReferenceTypeIds.HasProperty,
            TypeDefinitionId = VariableTypeIds.PropertyType,
            NodeId = new NodeId(owner.NodeId.Identifier + "." + name, NamespaceIndex),
            BrowseName = new QualifiedName(name, 0),
            DisplayName = new LocalizedText(name),
            WriteMask = AttributeWriteMask.None,
            UserWriteMask = AttributeWriteMask.None,
            DataType = dataType,
            ValueRank = ValueRanks.Scalar,
            AccessLevel = AccessLevels.CurrentRead,
            UserAccessLevel = AccessLevels.CurrentRead,
            Value = value,
            StatusCode = StatusCodes.Good,
            Timestamp = DateTime.UtcNow
        };
        owner.AddChild(p);
        if (PredefinedNodes.ContainsKey(owner.NodeId)) AddPredefinedNode(SystemContext, p);
    }

    // ---- values --------------------------------------------------------------------------------------------------

    public void ApplyPoints(string nodeId, IReadOnlyList<LunaLinkDataPoint> points)
    {
        lock (Lock)
        {
            if (!_nodes.TryGetValue(nodeId, out var node)) node = EnsureNode(nodeId, null);
            foreach (var p in points) ApplyPointLocked(node, p);
            SetLastSeen(node, DateTime.UtcNow);
        }
    }

    private void ApplyPointLocked(NodeEntry node, LunaLinkDataPoint p)
    {
        if (!node.TagsById.TryGetValue(p.TagId, out var tag))
        {
            var byName = string.IsNullOrWhiteSpace(p.TagName) ? null : NormalizePath(p.TagName!);
            if (byName != null && node.TagsByPath.TryGetValue(byName, out tag) && tag.Id == Guid.Empty && p.TagId != Guid.Empty)
            {
                tag.Id = p.TagId;
                node.TagsById[p.TagId] = tag;
            }
            else if (tag == null)
            {
                if (!node.DiscoveryComplete)
                {
                    node.Pending[p.TagId] = p;
                    return;
                }
                var path = byName is { Length: > 0 } ? byName : p.TagId.ToString();
                tag = CreateTag(node, path, p.TagId, p.DataType, p.TagName);
                tag.Variable.Description = null;
            }
        }

        var v = tag.Variable;
        try
        {
            if (tag.DataType == null)
            {
                // The type was unknown at creation; adopt the one of the first value.
                tag.DataType = p.DataType;
                v.DataType = LunaLinkTypeMap.DataTypeId(p.DataType);
                v.ValueRank = LunaLinkTypeMap.ValueRank(p.DataType);
            }
            v.Value = LunaLinkTypeMap.ToOpc(p.Value, tag.DataType.Value);
            v.StatusCode = LunaLinkTypeMap.Status(p.Quality);
        }
        catch (Exception ex) when (ex is InvalidCastException or FormatException or OverflowException)
        {
            _logger.LogWarning("LunaLink OPC UA: value of tag '{Tag}' of node '{NodeId}' does not fit {Type}: {Message}",
                tag.Path, node.NodeId, tag.DataType, ex.Message);
            v.StatusCode = StatusCodes.BadTypeMismatch;
        }
        v.Timestamp = p.Timestamp.UtcDateTime;
        v.ClearChangeMasks(SystemContext, false);
    }

    // ---- writes --------------------------------------------------------------------------------------------------

    /// <summary>
    /// Client writes. The command to the node is sent here, outside the node manager lock, so a value batch from the
    /// same node (which needs the lock) cannot delay the node's acknowledgement. Only after the node confirmed does the
    /// base class store the written value in the variable.
    /// </summary>
    public override void Write(OperationContext context, IList<WriteValue> nodesToWrite, IList<ServiceResult> errors)
    {
        for (var i = 0; i < nodesToWrite.Count; i++)
        {
            var wv = nodesToWrite[i];
            if (wv.AttributeId != Attributes.Value) continue;

            TagEntry? tag;
            lock (Lock) _tagsByNodeId.TryGetValue(wv.NodeId, out tag);
            if (tag == null) continue;

            ServiceResult? failure = null;
            if (!tag.Writable)
                failure = new ServiceResult(StatusCodes.BadNotWritable, new LocalizedText("The tag is not writable."));
            else if (!string.IsNullOrEmpty(wv.IndexRange))
                failure = new ServiceResult(StatusCodes.BadWriteNotSupported, new LocalizedText("Writing a part of an array is not supported."));
            else if (tag.DataType == null || wv.Value.Value == null)
                failure = new ServiceResult(StatusCodes.BadTypeMismatch);
            else
            {
                try { failure = SendWrite(tag, wv.Value.Value); }
                catch (Exception ex) when (ex is InvalidCastException or FormatException or OverflowException or ArgumentException)
                {
                    failure = new ServiceResult(StatusCodes.BadTypeMismatch, new LocalizedText(ex.Message));
                }
            }

            if (failure != null && ServiceResult.IsBad(failure))
            {
                errors[i] = failure;
                wv.Processed = true;
            }
        }
        base.Write(context, nodesToWrite, errors);
    }

    private ServiceResult? SendWrite(TagEntry tag, object value)
    {
        var node = _tracker.GetNode(tag.NodeId);
        if (node == null || !node.Connection.IsAlive)
            return new ServiceResult(StatusCodes.BadNotConnected, new LocalizedText($"Node '{tag.NodeId}' is not connected."));

        var type = tag.DataType!.Value;
        var cmd = new TagWriteCmdMessage
        {
            TagId = tag.Id.ToByteArray(),
            TagName = tag.Name ?? tag.Path,
            DataType = (byte)type,
            ValueBytes = LunaLinkValueEncoder.Encode(LunaLinkTypeMap.ToOpc(value, type), type)
        };
        using var cts = new CancellationTokenSource(_options.WriteTimeout);
        TagWriteAckMessage ack;
        try { ack = _tracker.SendWriteCommandWithResultAsync(tag.NodeId, cmd, cts.Token).GetAwaiter().GetResult(); }
        catch (OperationCanceledException) { return new ServiceResult(StatusCodes.BadTimeout); }
        var result = LunaLinkTypeMap.WriteResult(ack);
        return ServiceResult.IsGood(result) ? null : result;
    }
}
