/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.filesystem.viewfs;

import com.google.common.base.Splitter;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.filesystem.Location;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;

public final class ViewFsMountTable
{
    private static final Pattern REGEX_VAR_PATTERN = Pattern.compile("\\$((\\{\\w+\\})|(\\w+))");

    private final String name;
    private final Node root;
    private final Optional<MountLink> fallbackLink;
    private final List<RegexMountLink> regexLinks;
    private final ViewFsRenameStrategy renameStrategy;

    private ViewFsMountTable(
            String name,
            Node root,
            Optional<MountLink> fallbackLink,
            List<RegexMountLink> regexLinks,
            ViewFsRenameStrategy renameStrategy)
    {
        this.name = requireNonNull(name, "name is null");
        this.root = requireNonNull(root, "root is null");
        this.fallbackLink = requireNonNull(fallbackLink, "fallbackLink is null");
        this.regexLinks = ImmutableList.copyOf(requireNonNull(regexLinks, "regexLinks is null"));
        this.renameStrategy = requireNonNull(renameStrategy, "renameStrategy is null");
    }

    public String name()
    {
        return name;
    }

    public boolean hasRegexLinks()
    {
        return !regexLinks.isEmpty();
    }

    public ResolveResult resolve(String rawPath)
    {
        requireNonNull(rawPath, "rawPath is null");
        String normalizedPath = normalizeVirtualPath(rawPath);
        int trailingSlashCount = normalizedPath.isEmpty() ? 0 : countTrailingSlashes(rawPath);

        // Root path (never matched against regex mount links, matching Hadoop InodeTree)
        if (normalizedPath.isEmpty()) {
            if (root.link().isPresent()) {
                MountLink link = root.link().get();
                return new ResolvedLink(link, link.targetLocation(), "", Optional.of(root));
            }
            if (!root.children().isEmpty() || fallbackLink.isPresent()) {
                return new InternalDirectory("", root, fallbackLink, fallbackLink.map(MountLink::targetLocation));
            }
            return new NotInMountPoint("");
        }

        // linkMergeSlash maps all paths directly under root before regex matching, matching Hadoop InodeTree
        if (root.link().isPresent()) {
            MountLink link = root.link().get();
            Location target = appendRelativePath(link.targetLocation(), normalizedPath, trailingSlashCount);
            return new ResolvedLink(link, target, normalizedPath, Optional.empty());
        }

        // Regex mount links take precedence over static mount links, matching Hadoop InodeTree
        if (!regexLinks.isEmpty()) {
            String leadingSlashPath = "/" + collapseRepeatedSlashes(normalizedPath);
            for (RegexMountLink regexLink : regexLinks) {
                Optional<ResolvedLink> regexResult = regexLink.resolve(leadingSlashPath, trailingSlashCount);
                if (regexResult.isPresent()) {
                    return regexResult.get();
                }
            }
        }

        // Walk the static trie along non-empty path segments while preserving the exact blob-key remainder after a matched link
        Node current = root;
        Node deepestLinkNode = null;
        int deepestLinkRemainderStart = -1;

        int index = 0;
        int length = normalizedPath.length();
        boolean matchedAllSegments = true;

        while (index < length) {
            while (index < length && normalizedPath.charAt(index) == '/') {
                index++;
            }
            if (index >= length) {
                break;
            }
            int slash = normalizedPath.indexOf('/', index);
            int segmentEnd = (slash < 0) ? length : slash;
            String segment = normalizedPath.substring(index, segmentEnd);
            Node next = current.children().get(segment);
            if (next == null) {
                matchedAllSegments = false;
                break;
            }
            current = next;
            int oneSlashPast = (slash < 0) ? length : slash + 1;
            if (current.link().isPresent()) {
                deepestLinkNode = current;
                deepestLinkRemainderStart = oneSlashPast;
            }
            int nextIndex = oneSlashPast;
            while (nextIndex < length && normalizedPath.charAt(nextIndex) == '/') {
                nextIndex++;
            }
            index = nextIndex;
        }

        if (matchedAllSegments) {
            // Exact match on a mount link node
            if (current.link().isPresent()) {
                MountLink link = current.link().get();
                Location target = appendTrailingSlashes(link.targetLocation(), trailingSlashCount);
                return new ResolvedLink(link, target, "", Optional.of(current));
            }
            // Plain directory between nested mounts (e.g. /a -> X and /a/b/c -> Y, resolving /a/b):
            // resolve to the ancestor mount link while retaining current as matchedNode for child-mount checks
            if (deepestLinkNode != null) {
                MountLink link = deepestLinkNode.link().orElseThrow();
                String remainder = normalizedPath.substring(deepestLinkRemainderStart);
                Location target = appendRelativePath(link.targetLocation(), remainder, trailingSlashCount);
                return new ResolvedLink(link, target, remainder, Optional.of(current));
            }
            // Internal directory (has child mounts underneath, no ancestor mount link)
            Optional<Location> fallbackTarget = fallbackLink.map(link -> appendRelativePath(link.targetLocation(), normalizedPath, trailingSlashCount));
            return new InternalDirectory(normalizedPath, current, fallbackLink, fallbackTarget);
        }

        // Path did not match all segments in the trie: use deepest ancestor mount link if any
        if (deepestLinkNode != null) {
            MountLink link = deepestLinkNode.link().orElseThrow();
            String remainder = normalizedPath.substring(deepestLinkRemainderStart);
            Location target = appendRelativePath(link.targetLocation(), remainder, trailingSlashCount);
            return new ResolvedLink(link, target, remainder, Optional.empty());
        }

        // Fall back to linkFallback if configured
        if (fallbackLink.isPresent()) {
            MountLink link = fallbackLink.get();
            Location target = appendRelativePath(link.targetLocation(), normalizedPath, trailingSlashCount);
            return new ResolvedLink(link, target, normalizedPath, Optional.empty());
        }

        return new NotInMountPoint(normalizedPath);
    }

    public boolean areRenameCompatible(MountLink source, MountLink target)
    {
        if (!sameFileSystem(source.targetLocation(), target.targetLocation())) {
            return false;
        }
        return switch (renameStrategy) {
            case SAME_MOUNTPOINT -> source.mountPath().equals(target.mountPath())
                    && source.type() == target.type()
                    && source.targetLocation().equals(target.targetLocation());
            case SAME_TARGET_URI_ACROSS_MOUNTPOINT -> sameTargetRoot(source.targetLocation(), target.targetLocation());
            case SAME_FILESYSTEM_ACROSS_MOUNTPOINT -> true;
        };
    }

    public static boolean sameFileSystem(Location first, Location second)
    {
        if (!first.scheme().map(s -> s.toLowerCase(ENGLISH)).equals(second.scheme().map(s -> s.toLowerCase(ENGLISH)))) {
            return false;
        }
        if (!first.userInfo().equals(second.userInfo())) {
            return false;
        }
        if (!first.host().map(s -> s.toLowerCase(ENGLISH)).equals(second.host().map(s -> s.toLowerCase(ENGLISH)))) {
            return false;
        }
        return first.port().equals(second.port());
    }

    private static boolean sameTargetRoot(Location first, Location second)
    {
        return sameFileSystem(first, second) && stripTrailingSlash(first.path()).equals(stripTrailingSlash(second.path()));
    }

    /**
     * Collects all descendant mount links under {@code node}, paired with their virtual path relative to {@code node}.
     */
    public static List<ChildMount> descendantMounts(Node node)
    {
        ImmutableList.Builder<ChildMount> result = ImmutableList.builder();
        collectDescendantMounts(node, "", result);
        return result.build();
    }

    /**
     * Collects all intermediate virtual directory paths under {@code node} that lead to descendant mounts
     * (excluding mount links themselves).
     */
    public static Set<String> intermediateDirectoryPaths(Node node)
    {
        ImmutableSet.Builder<String> result = ImmutableSet.builder();
        collectIntermediateDirectories(node, "", result);
        return result.build();
    }

    private static void collectDescendantMounts(Node node, String prefix, ImmutableList.Builder<ChildMount> result)
    {
        for (Entry<String, Node> entry : node.children().entrySet()) {
            String childRelativePath = prefix.isEmpty() ? entry.getKey() : prefix + "/" + entry.getKey();
            Node child = entry.getValue();
            if (child.link().isPresent()) {
                result.add(new ChildMount(childRelativePath, child.link().get(), child));
            }
            else {
                collectDescendantMounts(child, childRelativePath, result);
            }
        }
    }

    private static void collectIntermediateDirectories(Node node, String prefix, ImmutableSet.Builder<String> result)
    {
        for (Entry<String, Node> entry : node.children().entrySet()) {
            String childRelativePath = prefix.isEmpty() ? entry.getKey() : prefix + "/" + entry.getKey();
            Node child = entry.getValue();
            if (child.link().isEmpty()) {
                result.add(childRelativePath);
                collectIntermediateDirectories(child, childRelativePath, result);
            }
        }
    }

    public static String normalizeVirtualPath(String rawPath)
    {
        // Strip leading slashes
        int start = 0;
        while (start < rawPath.length() && rawPath.charAt(start) == '/') {
            start++;
        }
        // Strip trailing slashes for lookup (caller preserves trailing-slash intent separately)
        int end = rawPath.length();
        while (end > start && rawPath.charAt(end - 1) == '/') {
            end--;
        }
        String trimmed = rawPath.substring(start, end);
        if (trimmed.isEmpty()) {
            return "";
        }

        // Fast path: if there are no "." or ".." path segments, preserve raw path (including any inner "//" blob keys)
        if (!hasDotSegments(trimmed)) {
            return trimmed;
        }

        // Normalize "." and ".." segments and reject traversal above root
        Deque<String> segments = new ArrayDeque<>();
        int index = 0;
        while (index < trimmed.length()) {
            int slash = trimmed.indexOf('/', index);
            int segmentEnd = (slash < 0) ? trimmed.length() : slash;
            String segment = trimmed.substring(index, segmentEnd);
            if (segment.equals("..")) {
                if (segments.isEmpty()) {
                    throw new IllegalArgumentException("Path traverses above root: " + rawPath);
                }
                segments.removeLast();
            }
            else if (!segment.isEmpty() && !segment.equals(".")) {
                segments.addLast(segment);
            }
            if (slash < 0) {
                break;
            }
            index = slash + 1;
        }
        return String.join("/", segments);
    }

    private static boolean hasDotSegments(String path)
    {
        int index = 0;
        int length = path.length();
        while (index < length) {
            int slash = path.indexOf('/', index);
            int end = (slash < 0) ? length : slash;
            int segmentLength = end - index;
            if (segmentLength == 1 && path.charAt(index) == '.') {
                return true;
            }
            if (segmentLength == 2 && path.charAt(index) == '.' && path.charAt(index + 1) == '.') {
                return true;
            }
            if (slash < 0) {
                break;
            }
            index = slash + 1;
        }
        return false;
    }

    public static Location normalizeTargetLocation(String rawTarget)
    {
        requireNonNull(rawTarget, "rawTarget is null");
        String trimmed = rawTarget.trim();
        checkArgument(!trimmed.isEmpty(), "Mount target URI is empty");
        URI uri;
        try {
            uri = new URI(trimmed);
        }
        catch (URISyntaxException e) {
            throw new IllegalArgumentException("Invalid mount target URI: " + rawTarget, e);
        }
        String scheme = uri.getScheme();
        checkArgument(scheme != null && !scheme.isEmpty(), "Mount target URI must have a scheme: %s", rawTarget);
        checkArgument(!uri.isOpaque(), "Mount target URI must be hierarchical: %s", rawTarget);

        // Decode URI path escapes (such as %20) to match Hadoop ChRootedFileSystem's URI.getPath() semantics
        String decodedPath = uri.getPath();
        if (decodedPath == null || decodedPath.isEmpty()) {
            decodedPath = "/";
        }
        String authority = uri.getAuthority();
        if (authority != null) {
            if (!decodedPath.startsWith("/")) {
                decodedPath = "/" + decodedPath;
            }
            return Location.of(scheme + "://" + authority + decodedPath);
        }
        if (!decodedPath.startsWith("/")) {
            decodedPath = "/" + decodedPath;
        }
        return Location.of(scheme + "://" + decodedPath);
    }

    public static Location appendRelativePath(Location base, String relativePath, boolean trailingSlash)
    {
        return appendRelativePath(base, relativePath, trailingSlash ? 1 : 0);
    }

    public static Location appendRelativePath(Location base, String relativePath, int trailingSlashCount)
    {
        if (relativePath.isEmpty()) {
            return appendTrailingSlashes(base, trailingSlashCount);
        }
        Location result;
        if (base.path().isEmpty() || base.path().endsWith("/")) {
            result = base.appendSuffix(relativePath);
        }
        else {
            result = base.appendSuffix("/" + relativePath);
        }
        return appendTrailingSlashes(result, trailingSlashCount);
    }

    private static Location appendTrailingSlashes(Location target, int trailingSlashCount)
    {
        if (trailingSlashCount <= 0) {
            return target;
        }
        if (target.path().isEmpty() || target.path().endsWith("/")) {
            return trailingSlashCount > 1 ? target.appendSuffix("/".repeat(trailingSlashCount - 1)) : target;
        }
        return target.appendSuffix("/".repeat(trailingSlashCount));
    }

    private static int countTrailingSlashes(String path)
    {
        int count = 0;
        for (int i = path.length() - 1; i >= 0 && path.charAt(i) == '/'; i--) {
            count++;
        }
        return count;
    }

    private static String stripLeadingSlashes(String path)
    {
        int start = 0;
        while (start < path.length() && path.charAt(start) == '/') {
            start++;
        }
        return path.substring(start);
    }

    public static String collapseRepeatedSlashes(String path)
    {
        if (!path.contains("//")) {
            return path;
        }
        StringBuilder builder = new StringBuilder(path.length());
        boolean previousSlash = false;
        for (int i = 0; i < path.length(); i++) {
            char c = path.charAt(i);
            if (c == '/') {
                if (!previousSlash) {
                    builder.append(c);
                }
                previousSlash = true;
            }
            else {
                builder.append(c);
                previousSlash = false;
            }
        }
        return builder.toString();
    }

    public static String stripTrailingSlash(String path)
    {
        int end = path.length();
        while (end > 0 && path.charAt(end - 1) == '/') {
            end--;
        }
        return path.substring(0, end);
    }

    public enum LinkType
    {
        SINGLE,
        FALLBACK,
        MERGE_SLASH,
        REGEX,
    }

    public record MountLink(String mountPath, Location targetLocation, LinkType type)
    {
        public MountLink
        {
            requireNonNull(mountPath, "mountPath is null");
            requireNonNull(targetLocation, "targetLocation is null");
            requireNonNull(type, "type is null");
        }
    }

    public record ChildMount(String relativePath, MountLink link, Node node)
    {
        public ChildMount
        {
            requireNonNull(relativePath, "relativePath is null");
            requireNonNull(link, "link is null");
            requireNonNull(node, "node is null");
        }
    }

    public static final class Node
    {
        private final Map<String, Node> children;
        private final Optional<MountLink> link;

        private Node(Map<String, Node> children, Optional<MountLink> link)
        {
            this.children = ImmutableMap.copyOf(new TreeMap<>(requireNonNull(children, "children is null")));
            this.link = requireNonNull(link, "link is null");
        }

        public Map<String, Node> children()
        {
            return children;
        }

        public Optional<MountLink> link()
        {
            return link;
        }

        public boolean hasChildMounts()
        {
            return !children.isEmpty();
        }
    }

    public sealed interface ResolveResult
            permits InternalDirectory,
                    NotInMountPoint,
                    ResolvedLink {}

    public record ResolvedLink(
            MountLink mountLink,
            Location targetLocation,
            String remainingPath,
            Optional<Node> matchedNode)
            implements ResolveResult
    {
        public ResolvedLink
        {
            requireNonNull(mountLink, "mountLink is null");
            requireNonNull(targetLocation, "targetLocation is null");
            requireNonNull(remainingPath, "remainingPath is null");
            requireNonNull(matchedNode, "matchedNode is null");
        }

        public boolean hasChildMounts()
        {
            return matchedNode.map(Node::hasChildMounts).orElse(false);
        }

        public boolean isMountPointRoot()
        {
            return remainingPath.isEmpty() && mountLink.type() != LinkType.FALLBACK;
        }
    }

    public record InternalDirectory(
            String normalizedPath,
            Node node,
            Optional<MountLink> fallbackLink,
            Optional<Location> fallbackTarget)
            implements ResolveResult
    {
        public InternalDirectory
        {
            requireNonNull(normalizedPath, "normalizedPath is null");
            requireNonNull(node, "node is null");
            requireNonNull(fallbackLink, "fallbackLink is null");
            requireNonNull(fallbackTarget, "fallbackTarget is null");
        }
    }

    public record NotInMountPoint(String normalizedPath)
            implements ResolveResult
    {
        public NotInMountPoint
        {
            requireNonNull(normalizedPath, "normalizedPath is null");
        }
    }

    private static final class RegexMountLink
    {
        private final Pattern pattern;
        private final String targetTemplate;

        private RegexMountLink(String regex, String targetTemplate)
        {
            this.pattern = Pattern.compile(regex);
            this.targetTemplate = requireNonNull(targetTemplate, "targetTemplate is null");
        }

        Optional<ResolvedLink> resolve(String leadingSlashPath, int trailingSlashCount)
        {
            Matcher matcher = pattern.matcher(leadingSlashPath);
            String resolvedDst = targetTemplate;
            String matchedPrefix = "";
            int matchCount = 0;
            while (matcher.find()) {
                matchedPrefix = leadingSlashPath.substring(0, matcher.end());
                resolvedDst = substitutePlaceholders(resolvedDst, matcher);
                matchCount++;
            }
            if (matchCount == 0) {
                return Optional.empty();
            }
            String remainder = stripLeadingSlashes(leadingSlashPath.substring(matchedPrefix.length()));
            Location targetBase = normalizeTargetLocation(resolvedDst);
            Location target = appendRelativePath(targetBase, remainder, trailingSlashCount);
            MountLink mountLink = new MountLink(matchedPrefix, targetBase, LinkType.REGEX);
            return Optional.of(new ResolvedLink(mountLink, target, remainder, Optional.empty()));
        }

        private static String substitutePlaceholders(String template, Matcher sourceMatcher)
        {
            Matcher varMatcher = REGEX_VAR_PATTERN.matcher(template);
            StringBuilder result = new StringBuilder();
            while (varMatcher.find()) {
                String nameOrIndex = varMatcher.group(1);
                if (nameOrIndex.startsWith("{") && nameOrIndex.endsWith("}")) {
                    nameOrIndex = nameOrIndex.substring(1, nameOrIndex.length() - 1);
                }
                String groupValue = extractGroup(sourceMatcher, nameOrIndex);
                String replacement = groupValue != null ? groupValue : varMatcher.group(0);
                varMatcher.appendReplacement(result, Matcher.quoteReplacement(replacement));
            }
            varMatcher.appendTail(result);
            return result.toString();
        }

        private static String extractGroup(Matcher matcher, String nameOrIndex)
        {
            boolean isNumeric = !nameOrIndex.isEmpty() && nameOrIndex.chars().allMatch(Character::isDigit);
            if (isNumeric) {
                try {
                    int groupIndex = Integer.parseInt(nameOrIndex);
                    if (groupIndex <= matcher.groupCount()) {
                        return matcher.group(groupIndex);
                    }
                }
                catch (NumberFormatException _) {
                    return null;
                }
                return null;
            }
            try {
                return matcher.group(nameOrIndex);
            }
            catch (IllegalArgumentException _) {
                return null;
            }
        }
    }

    public static Builder builder(String name)
    {
        return new Builder(name);
    }

    public static final class Builder
    {
        private final String name;
        private final Map<String, Location> links = new LinkedHashMap<>();
        // Sorted lexicographically to match Hadoop InodeTree.getLinkEntries() ordering
        private final Map<String, String> regexLinks = new TreeMap<>();
        private Optional<Location> fallback = Optional.empty();
        private Optional<Location> mergeSlash = Optional.empty();
        private boolean nestedMountPointSupported = true;
        private ViewFsRenameStrategy renameStrategy = ViewFsRenameStrategy.SAME_MOUNTPOINT;

        private Builder(String name)
        {
            this.name = requireNonNull(name, "name is null");
        }

        public Builder addLink(String mountPath, Location target)
        {
            requireNonNull(mountPath, "mountPath is null");
            requireNonNull(target, "target is null");
            checkArgument(mountPath.startsWith("/"), "Mount link path must be absolute: %s", mountPath);
            List<String> segments = Splitter.on('/').omitEmptyStrings().splitToList(normalizeVirtualPath(mountPath));
            checkArgument(!segments.isEmpty(), "Mount link path cannot be root '/': use linkMergeSlash instead");
            String normalized = String.join("/", segments);
            checkArgument(!links.containsKey(normalized), "Duplicate mount point '/%s' in mount table '%s'", normalized, name);
            links.put(normalized, target);
            return this;
        }

        public Builder setFallback(Location target)
        {
            this.fallback = Optional.of(requireNonNull(target, "target is null"));
            return this;
        }

        public Builder setMergeSlash(Location target)
        {
            this.mergeSlash = Optional.of(requireNonNull(target, "target is null"));
            return this;
        }

        public Builder addRegexLink(String regex, String targetTemplate)
        {
            regexLinks.put(requireNonNull(regex, "regex is null"), requireNonNull(targetTemplate, "targetTemplate is null"));
            return this;
        }

        public Builder setNestedMountPointSupported(boolean nestedMountPointSupported)
        {
            this.nestedMountPointSupported = nestedMountPointSupported;
            return this;
        }

        public Builder setRenameStrategy(ViewFsRenameStrategy renameStrategy)
        {
            this.renameStrategy = requireNonNull(renameStrategy, "renameStrategy is null");
            return this;
        }

        public ViewFsMountTable build()
        {
            if (mergeSlash.isPresent()) {
                checkArgument(links.isEmpty() && fallback.isEmpty(),
                        "Mount table '%s' cannot combine linkMergeSlash with link or linkFallback",
                        name);
                MountLink rootLink = new MountLink("/", mergeSlash.get(), LinkType.MERGE_SLASH);
                Node rootNode = new Node(ImmutableMap.of(), Optional.of(rootLink));
                List<RegexMountLink> compiledRegex = regexLinks.entrySet().stream()
                        .map(entry -> new RegexMountLink(entry.getKey(), entry.getValue()))
                        .toList();
                return new ViewFsMountTable(name, rootNode, Optional.empty(), compiledRegex, renameStrategy);
            }

            MutableNode mutableRoot = new MutableNode("/");
            for (Entry<String, Location> entry : links.entrySet()) {
                String normalizedPath = entry.getKey();
                Location target = entry.getValue();
                List<String> segments = Splitter.on('/').splitToList(normalizedPath);
                MutableNode current = mutableRoot;
                StringBuilder pathBuilder = new StringBuilder();
                for (String segment : segments) {
                    if (current.link != null && !nestedMountPointSupported) {
                        throw new IllegalArgumentException(
                                "Nested mount point '/%s' under '%s' is not supported in mount table '%s'"
                                        .formatted(normalizedPath, current.fullPath, name));
                    }
                    pathBuilder.append('/').append(segment);
                    String fullPath = pathBuilder.toString();
                    current = current.children.computeIfAbsent(segment, _ -> new MutableNode(fullPath));
                }
                if (!current.children.isEmpty() && !nestedMountPointSupported) {
                    throw new IllegalArgumentException(
                            "Nested mount point '/%s' conflicts with existing child mount in mount table '%s'"
                                    .formatted(normalizedPath, name));
                }
                current.link = new MountLink("/" + normalizedPath, target, LinkType.SINGLE);
            }

            Optional<MountLink> fallbackMount = fallback.map(target -> new MountLink("/", target, LinkType.FALLBACK));
            List<RegexMountLink> compiledRegex = regexLinks.entrySet().stream()
                    .map(entry -> new RegexMountLink(entry.getKey(), entry.getValue()))
                    .toList();
            return new ViewFsMountTable(name, mutableRoot.freeze(), fallbackMount, compiledRegex, renameStrategy);
        }

        private static final class MutableNode
        {
            private final String fullPath;
            private final Map<String, MutableNode> children = new HashMap<>();
            private MountLink link;

            private MutableNode(String fullPath)
            {
                this.fullPath = fullPath;
            }

            private Node freeze()
            {
                Map<String, Node> frozenChildren = new TreeMap<>();
                for (Entry<String, MutableNode> entry : children.entrySet()) {
                    frozenChildren.put(entry.getKey(), entry.getValue().freeze());
                }
                return new Node(frozenChildren, Optional.ofNullable(link));
            }
        }
    }
}
