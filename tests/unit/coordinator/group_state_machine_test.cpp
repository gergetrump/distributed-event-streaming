#include "coordinator/group_state_machine.hpp"

#include <gtest/gtest.h>

#include <initializer_list>

using coordinator::GroupState;
using coordinator::GroupStateMachine;

TEST(GroupStateMachine, FirstRebalanceEndsWithStableAssignments) {
    GroupStateMachine group;
    EXPECT_EQ(group.state(), GroupState::Empty);
    ASSERT_TRUE(group.tryTransition(GroupState::PreparingRebalance));
    EXPECT_EQ(group.state(), GroupState::PreparingRebalance);
    ASSERT_TRUE(group.tryTransition(GroupState::CompletingRebalance));
    EXPECT_EQ(group.state(), GroupState::CompletingRebalance);
    ASSERT_TRUE(group.tryTransition(GroupState::Stable));
    EXPECT_EQ(group.state(), GroupState::Stable);
}

TEST(GroupStateMachine, MembershipChangesCanRestartAPendingOrStableAssignment) {
    GroupStateMachine group;
    ASSERT_TRUE(group.tryTransition(GroupState::PreparingRebalance));
    ASSERT_TRUE(group.tryTransition(GroupState::CompletingRebalance));
    ASSERT_TRUE(group.tryTransition(GroupState::PreparingRebalance));
    ASSERT_TRUE(group.tryTransition(GroupState::CompletingRebalance));
    ASSERT_TRUE(group.tryTransition(GroupState::Stable));
    ASSERT_TRUE(group.tryTransition(GroupState::PreparingRebalance));
    EXPECT_TRUE(group.tryTransition(GroupState::Empty));
    EXPECT_EQ(group.state(), GroupState::Empty);
}

TEST(GroupStateMachine, RejectsInvalidTransitionsWithoutChangingState) {
    using enum GroupState;
    GroupStateMachine group;
    for (auto target : {Empty, CompletingRebalance, Stable}) {
        EXPECT_FALSE(group.tryTransition(target));
        EXPECT_EQ(group.state(), Empty);
    }
    ASSERT_TRUE(group.tryTransition(PreparingRebalance));
    for (auto target : {PreparingRebalance, Stable}) {
        EXPECT_FALSE(group.tryTransition(target));
        EXPECT_EQ(group.state(), PreparingRebalance);
    }
    ASSERT_TRUE(group.tryTransition(CompletingRebalance));
    for (auto target : {Empty, CompletingRebalance}) {
        EXPECT_FALSE(group.tryTransition(target));
        EXPECT_EQ(group.state(), CompletingRebalance);
    }
    ASSERT_TRUE(group.tryTransition(Stable));
    for (auto target : {Empty, CompletingRebalance, Stable}) {
        EXPECT_FALSE(group.tryTransition(target));
        EXPECT_EQ(group.state(), Stable);
    }
}

TEST(GroupStateMachine, AnyGroupCanBeRetiredAndCannotRejoin) {
    using enum GroupState;
    GroupStateMachine group;
    for (auto state : {Empty, PreparingRebalance, CompletingRebalance, Stable}) {
        if (state != Empty) {
            ASSERT_TRUE(group.tryTransition(state));
        }
        auto retired = group;
        ASSERT_TRUE(retired.tryTransition(Dead));
        EXPECT_TRUE(retired.tryTransition(Dead));
        for (auto target : {Empty, PreparingRebalance, CompletingRebalance, Stable}) {
            EXPECT_FALSE(retired.tryTransition(target));
            EXPECT_EQ(retired.state(), Dead);
        }
    }
}
