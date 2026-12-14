package io.multipaper.shreddedpaper.loom;

import io.multipaper.shreddedpaper.commands.LoomPlayerMigrationCommand;
import org.bukkit.command.CommandSender;
import org.bukkit.command.ConsoleCommandSender;
import org.junit.jupiter.api.Test;
import org.junit.platform.suite.api.SelectClasses;
import org.junit.platform.suite.api.Suite;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class LoomPlayerMigrationCommandTest {
    private static final UUID PLAYER_ID = UUID.fromString("3f2504e0-4f89-11d3-9a0c-0305e82c3301");

    @Test
    void consoleIsAllowedButOtherSendersNeedBothOpAndPermission() {
        LoomPlayerMigrationCommand command = new LoomPlayerMigrationCommand();
        assertEquals("loom-player-migration", command.getName());
        assertEquals("shreddedpaper.command.loom-player-migration", command.getPermission());
        assertTrue(LoomPlayerMigrationCommand.isAuthorized(mock(ConsoleCommandSender.class)));

        CommandSender authorizedOp = mock(CommandSender.class);
        when(authorizedOp.isOp()).thenReturn(true);
        when(authorizedOp.hasPermission(command.getPermission())).thenReturn(true);
        assertTrue(LoomPlayerMigrationCommand.isAuthorized(authorizedOp));

        CommandSender opWithoutPermission = mock(CommandSender.class);
        when(opWithoutPermission.isOp()).thenReturn(true);
        assertFalse(LoomPlayerMigrationCommand.isAuthorized(opWithoutPermission));

        CommandSender permittedNonOp = mock(CommandSender.class);
        when(permittedNonOp.hasPermission(command.getPermission())).thenReturn(true);
        assertFalse(LoomPlayerMigrationCommand.isAuthorized(permittedNonOp));
        assertFalse(LoomPlayerMigrationCommand.isAuthorized(mock(CommandSender.class)));
    }

    @Test
    void ordinarySenderIsRejectedBeforeServerOrCoreAccess() {
        LoomPlayerMigrationCommand command = new LoomPlayerMigrationCommand();
        CommandSender sender = mock(CommandSender.class);

        assertTrue(command.execute(sender, "loom-player-migration", new String[] {"start", "Alice", "node-b"}));

        verify(sender).sendMessage(contains("authorized operator"));
        verify(sender, never()).getServer();
    }

    @Test
    void validatesEverySubcommandArity() {
        assertInstanceOf(LoomPlayerMigrationCommand.Arguments.Start.class,
                parse("start", "Alice", "node-b"));
        assertInvalid("start", "Alice");
        assertInvalid("start", "Alice", "node-b", "extra");

        assertInstanceOf(LoomPlayerMigrationCommand.Arguments.PrepareTarget.class,
                parse("prepare-target", PLAYER_ID.toString(), "1", "64", "-2.5", "90", "-45"));
        assertInvalid("prepare-target", PLAYER_ID.toString(), "1", "64", "-2.5", "90");
        assertInvalid("prepare-target", PLAYER_ID.toString(), "1", "64", "-2.5", "90", "-45", "extra");

        assertInstanceOf(LoomPlayerMigrationCommand.Arguments.Commit.class,
                parse("commit", PLAYER_ID.toString(), "localhost", "25565"));
        assertInvalid("commit", PLAYER_ID.toString(), "localhost");
        assertInvalid("commit", PLAYER_ID.toString(), "localhost", "25565", "extra");
        assertInvalid("unknown");
        assertInvalid();
    }

    @Test
    void parsesUuidCoordinatesAndRotationWithoutServerState() {
        LoomPlayerMigrationCommand.Arguments.PrepareTarget parsed = assertInstanceOf(
                LoomPlayerMigrationCommand.Arguments.PrepareTarget.class,
                parse("prepare-target", PLAYER_ID.toString().toUpperCase(), "1.25", "64", "-2.5", "90", "-45.5"));
        assertEquals(PLAYER_ID, parsed.playerId());
        assertEquals(1.25, parsed.x());
        assertEquals(64.0, parsed.y());
        assertEquals(-2.5, parsed.z());
        assertEquals(90.0F, parsed.yaw());
        assertEquals(-45.5F, parsed.pitch());

        assertInvalid("prepare-target", "1-1-1-1-1", "1", "64", "-2.5", "90", "-45");
        assertInvalid("prepare-target", PLAYER_ID.toString(), "not-a-number", "64", "-2.5", "90", "-45");
        assertInvalid("prepare-target", PLAYER_ID.toString(), "NaN", "64", "-2.5", "90", "-45");
        assertInvalid("prepare-target", PLAYER_ID.toString(), "1", "Infinity", "-2.5", "90", "-45");
        assertInvalid("prepare-target", PLAYER_ID.toString(), "1", "64", "-2.5", "NaN", "-45");
        assertInvalid("prepare-target", PLAYER_ID.toString(), "1", "64", "-2.5", "90", "Infinity");
        assertInvalid("commit", "not-a-uuid", "localhost", "25565");
    }

    @Test
    void commitAcceptsOnlyTheThreeExactLoopbackHostsAndPreservesTheirSpelling() {
        for (String host : new String[] {"localhost", "127.0.0.1", "::1"}) {
            LoomPlayerMigrationCommand.Arguments.Commit parsed = assertInstanceOf(
                    LoomPlayerMigrationCommand.Arguments.Commit.class,
                    parse("commit", PLAYER_ID.toString(), host, "25565"));
            assertEquals(host, parsed.host());
            assertEquals(25565, parsed.port());
        }

        for (String host : new String[] {"LOCALHOST", "127.0.0.2", "0.0.0.0", "[::1]", "::",
                "localhost.", "example.com", " 127.0.0.1", "127.0.0.1 "}) {
            assertInvalid("commit", PLAYER_ID.toString(), host, "25565");
        }
    }

    @Test
    void commitPortIsACanonicalIntegerInTheInclusiveRange() {
        for (String port : new String[] {"1", "25565", "65535"}) {
            LoomPlayerMigrationCommand.Arguments.Commit parsed = assertInstanceOf(
                    LoomPlayerMigrationCommand.Arguments.Commit.class,
                    parse("commit", PLAYER_ID.toString(), "127.0.0.1", port));
            assertEquals(Integer.parseInt(port), parsed.port());
        }

        for (String port : new String[] {"0", "-1", "65536", "2147483648", "+1", "01", "00025565",
                "1.0", " 1", "1 ", "", "abc"}) {
            assertInvalid("commit", PLAYER_ID.toString(), "127.0.0.1", port);
        }
    }

    private static LoomPlayerMigrationCommand.Arguments parse(String... args) {
        return LoomPlayerMigrationCommand.parseArguments(args);
    }

    private static void assertInvalid(String... args) {
        assertThrows(IllegalArgumentException.class, () -> LoomPlayerMigrationCommand.parseArguments(args));
    }
}

/** Keeps command validation discoverable by the repository's *TestSuite scan. */
@Suite
@SelectClasses(LoomPlayerMigrationCommandTest.class)
final class LoomPlayerMigrationCommandTestSuite {
}
