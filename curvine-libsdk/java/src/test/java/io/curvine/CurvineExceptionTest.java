// Copyright 2025 OPPO.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package io.curvine;

import io.curvine.exception.CurvineException;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;

public class CurvineExceptionTest {
    @Test
    public void errorCodesStayInLockstepWithErrorKind() {
        Assert.assertEquals(29, CurvineException.BLOCK_NOT_FOUND);
        Assert.assertEquals(30, CurvineException.READ_ONLY);
        Assert.assertEquals(31, CurvineException.NO_AVAILABLE_WORKER);
        Assert.assertEquals(32, CurvineException.NO_LOCAL_PATH);
        Assert.assertEquals(33, CurvineException.TRANSFER_OVERLOADED);
        Assert.assertEquals(34, CurvineException.TRANSFER_STORE_UNAVAILABLE);
        Assert.assertEquals(35, CurvineException.TRANSFER_ALREADY_RUNNING);
        Assert.assertEquals(36, CurvineException.TRANSFER_TARGET_CONFLICT);
        Assert.assertEquals(37, CurvineException.SNAPSHOT_NOT_READY);
        Assert.assertEquals(38, CurvineException.ENCODE);
        Assert.assertEquals(39, CurvineException.DECODE);
        Assert.assertEquals(40, CurvineException.CROSS_DEVICE);
        Assert.assertEquals(41, CurvineException.NAME_TOO_LONG);
        Assert.assertEquals(42, CurvineException.OPEN_RAFT);
        Assert.assertEquals(10000, CurvineException.COMMON);
    }

    @Test
    public void createPreservesNameTooLongErrno() {
        IOException error = CurvineException.create(
                CurvineException.NAME_TOO_LONG, "path is 500 bytes, limit 300");

        Assert.assertTrue(error instanceof CurvineException);
        Assert.assertEquals(CurvineException.NAME_TOO_LONG, ((CurvineException) error).getErrno());
        Assert.assertTrue(error.getMessage().contains("[errno 41]"));
    }
}
